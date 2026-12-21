//! Helpers to see what the reporter sends, through an httpmock server.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use httpmock::Method::POST;
use httpmock::{HttpMockRequest, HttpMockResponse, MockServer, When};
use mosaicod_core::types;
use mosaicod_usage::{Config, UsageReporter};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use prost::Message;

/// The edition of every reporter these tests build.
pub(crate) const EDITION: &str = "test";

/// The installation creation time of every reporter these tests build.
const INSTALLATION_CREATION_TIME: jiff::Timestamp =
    jiff::Timestamp::constant(1_700_000_000, 500_000_000);

/// The instance creation time of every reporter these tests build.
const INSTANCE_CREATION_TIME: jiff::Timestamp = jiff::Timestamp::constant(1_800_000_000, 0);

/// The operating system name of every reporter these tests build.
pub(crate) const OS_NAME: &str = "Ubuntu";

/// The operating system version of every reporter these tests build.
pub(crate) const OS_VERSION: &str = "24.04";

/// Hands a new reporter to `emit`, which drops it, and returns the body of the one request
/// the endpoint got. The request must also meet `when`, or the endpoint answers `404` and
/// the test fails.
///
/// The reporter has the installation creation time only when it has an installation ID, as
/// when both are read from the database.
pub(crate) fn report(
    installation_id: Option<types::Uuid>,
    instance_id: i32,
    when: impl FnOnce(When) -> When,
    emit: impl FnOnce(UsageReporter),
) -> ExportLogsServiceRequest {
    let endpoint = MockServer::start();

    let body = Arc::new(Mutex::new(Vec::new()));
    let received = body.clone();
    let export = endpoint.mock(|request, then| {
        when(request.method(POST).path("/v1/logs"));
        then.respond_with(move |request: &HttpMockRequest| {
            *received.lock().unwrap() = request.body_ref().to_vec();
            HttpMockResponse::builder().status(200).build()
        });
    });

    let reporter = UsageReporter::new(Config {
        endpoint: endpoint.url("/v1/logs").parse().unwrap(),
        edition: EDITION,
        installation_creation_time: installation_id.as_ref().map(|_| INSTALLATION_CREATION_TIME),
        installation_id,
        instance_id,
        instance_creation_time: INSTANCE_CREATION_TIME,
        os_name: Some(OS_NAME.to_owned()),
        os_version: Some(OS_VERSION.to_owned()),
    })
    .unwrap();
    // Returns once the export has ended, since dropping the reporter waits for it.
    emit(reporter);

    export.assert();
    ExportLogsServiceRequest::decode(body.lock().unwrap().as_slice()).unwrap()
}

/// The attributes as `key → string value`, for the string-valued ones.
pub(crate) fn strings(attributes: &[KeyValue]) -> HashMap<String, String> {
    attributes
        .iter()
        .filter_map(|kv| match kv.value.as_ref() {
            Some(AnyValue {
                value: Some(any_value::Value::StringValue(s)),
            }) => Some((kv.key.clone(), s.clone())),
            _ => None,
        })
        .collect()
}
