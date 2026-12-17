//! The HTTP client the OpenTelemetry exporter sends through, which leaves out the
//! customer's headers.
//!
//! The OpenTelemetry exporter, `LogExporter` of `opentelemetry-otlp`, adds the
//! headers of `OTEL_EXPORTER_OTLP_LOGS_HEADERS` (or of `OTEL_EXPORTER_OTLP_HEADERS`, when
//! that one is unset) to every request: unlike its other settings, values set in code can't
//! override them. A customer who sets them for their own collector, often with a vendor API
//! key in them, would send that key to us along with the usage reports, so
//! [`OwnHeadersOnly`] drops them.
//!
//! The client blocks the thread that sends, which is the thread the SDK's batch processor
//! exports from, so exporting needs no Tokio runtime. Like any blocking `reqwest` client, it
//! must not be built or used inside one.

use std::fmt::Display;
use std::time::Duration;

use async_trait::async_trait;
use opentelemetry_http::{Bytes, HttpClient, HttpError, Request, Response};
use reqwest::blocking::Client;
use reqwest::header::{CONTENT_ENCODING, CONTENT_TYPE, HeaderMap};

/// Sends each request with only the headers that describe its body (`Content-Type` and
/// `Content-Encoding`), plus the headers and the `User-Agent` given to
/// [`OwnHeadersOnly::new`].
#[derive(Debug)]
pub struct OwnHeadersOnly {
    /// Sends the requests.
    client: Client,

    /// Told why a request failed, see [`OwnHeadersOnly::new`].
    on_failure: fn(&dyn Display),
}

impl OwnHeadersOnly {
    /// Builds a client that sends `headers` with every request. `timeout` bounds each
    /// request, connection included.
    ///
    /// `on_failure` gets why a request failed, or the status the endpoint answered when it
    /// isn't a success, for the caller to log as it sees fit. Either way, the exporter
    /// retries a few times, then drops the batch.
    ///
    /// # Errors
    ///
    /// Returns the error of `reqwest` when the client can't be built, for example because
    /// none of the system's root certificates can be parsed.
    pub fn new(
        user_agent: &str,
        timeout: Duration,
        headers: HeaderMap,
        on_failure: fn(&dyn Display),
    ) -> Result<Self, reqwest::Error> {
        // reqwest is built without a bundled crypto provider, so we install aws-lc-rs, which
        // supports post-quantum key exchange, as the process default. An error only means
        // that a provider is already installed.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

        let client = Client::builder()
            .user_agent(user_agent)
            .timeout(timeout)
            .default_headers(headers)
            .build()?;

        Ok(Self { client, on_failure })
    }

    /// Sends `request` and waits for the response.
    fn send(&self, request: Request<Bytes>) -> Result<Response<Bytes>, HttpError> {
        let (parts, body) = request.into_parts();

        let mut outgoing = self
            .client
            .request(parts.method, parts.uri.to_string())
            .body(body);
        for name in [CONTENT_TYPE, CONTENT_ENCODING] {
            if let Some(value) = parts.headers.get(&name) {
                outgoing = outgoing.header(name, value);
            }
        }

        let mut response = outgoing.send().inspect_err(|e| (self.on_failure)(e))?;
        let status = response.status();
        if !status.is_success() {
            (self.on_failure)(&format_args!("the endpoint answered {status}"));
        }

        // Forward the status and the headers: the exporter reads `Retry-After` from them to
        // back off when throttled.
        let headers = std::mem::take(response.headers_mut());
        let body = response.bytes().inspect_err(|e| (self.on_failure)(e))?;
        let mut forwarded = Response::new(body);
        *forwarded.status_mut() = status;
        *forwarded.headers_mut() = headers;
        Ok(forwarded)
    }
}

#[async_trait]
impl HttpClient for OwnHeadersOnly {
    async fn send_bytes(&self, request: Request<Bytes>) -> Result<Response<Bytes>, HttpError> {
        self.send(request)
    }
}

#[cfg(test)]
mod tests {
    use httpmock::Method::POST;
    use httpmock::MockServer;
    use reqwest::header::HeaderValue;

    use super::*;

    /// The headers that the exporter adds, such as those of `OTEL_EXPORTER_OTLP_HEADERS`,
    /// are dropped, and the given ones are sent instead.
    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute aws-lc C code")]
    fn sends_only_the_body_headers_and_its_own() {
        let endpoint = MockServer::start();
        let export = endpoint.mock(|when, then| {
            when.method(POST)
                .path("/v1/logs")
                .header("content-type", "application/x-protobuf")
                .header("authorization", "Bearer own")
                .header("user-agent", "mosaicod-test")
                .header_missing("x-vendor-key");
            then.status(200);
        });

        let mut headers = HeaderMap::new();
        let _ = headers.insert("authorization", HeaderValue::from_static("Bearer own"));
        let client =
            OwnHeadersOnly::new("mosaicod-test", Duration::from_secs(5), headers, |_| {}).unwrap();

        let request = Request::post(endpoint.url("/v1/logs"))
            .header("content-type", "application/x-protobuf")
            .header("authorization", "Bearer from-otel-variables")
            .header("x-vendor-key", "secret")
            .body(Bytes::new())
            .unwrap();
        assert_eq!(client.send(request).unwrap().status(), 200);

        export.assert();
    }
}
