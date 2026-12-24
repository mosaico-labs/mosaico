use std::sync::Arc;
use std::time::{Duration, SystemTime};

use mosaicod_config::default;
use mosaicod_otlp::OwnHeadersOnly;
use opentelemetry::KeyValue;
use opentelemetry::logs::{AnyValue, LogRecord, Logger, LoggerProvider, Severity};
use opentelemetry_otlp::{LogExporter, Protocol, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::{
    BatchConfigBuilder, BatchLogProcessor, OTEL_BLRP_MAX_EXPORT_BATCH_SIZE_DEFAULT,
    OTEL_BLRP_MAX_QUEUE_SIZE_DEFAULT, OTEL_BLRP_SCHEDULE_DELAY_DEFAULT, SdkLogger,
    SdkLoggerProvider,
};
use reqwest::header::HeaderMap;
use sysinfo::System;
use tracing::debug;

use crate::{Config, Error};

/// How long exporting one batch may take, retries and connections included.
const EXPORT_TIMEOUT: Duration = Duration::from_secs(10);

/// The [instrumentation scope](opentelemetry::InstrumentationScope) of every usage record:
/// the name of the component that emits them.
const SCOPE: &str = "mosaicod.usage";

/// Event name of the record sent once at startup.
const IDENTITY_EVENT: &str = "mosaicod.identity";

/// Event name of the record sent periodically while the process runs.
const HEARTBEAT_EVENT: &str = "mosaicod.heartbeat";

/// Event name of the record sent once when the process stops gracefully.
const SHUTDOWN_EVENT: &str = "mosaicod.shutdown";

/// How times are sent: ISO 8601 in UTC, to the second.
const TIME_FORMAT: &str = "%Y-%m-%dT%H:%M:%SZ";

/// The installation ID sent when the real one couldn't be read: the nil UUID, so the
/// attribute is still a valid UUID.
const UNKNOWN_INSTALLATION_ID: &str = "00000000-0000-0000-0000-000000000000";

/// Sends usage events. Cheap to clone: clones share the same queue and exporter.
///
/// Dropping the last clone emits the shutdown event, which records that this process is
/// stopping gracefully, sends what is still queued, then stops the export thread. It blocks
/// until those exports end, at most 10 seconds when the endpoint doesn't answer: what isn't
/// sent by then is lost.
#[derive(Clone)]
pub struct UsageReporter {
    inner: Arc<Inner>,
}

/// What the clones of a [`UsageReporter`] share.
struct Inner {
    /// Emits the records.
    logger: SdkLogger,

    /// Shut down when the last clone drops, right after the shutdown event is emitted.
    provider: SdkLoggerProvider,
}

impl UsageReporter {
    /// Starts the export thread.
    ///
    /// # Errors
    ///
    /// Returns [`Error::HttpClient`] when the HTTP client can't be built, for example because
    /// none of the system's root certificates can be parsed, and [`Error::Exporter`] when
    /// the exporter can't be built.
    pub fn new(config: Config) -> Result<Self, Error> {
        let installation_id = config
            .installation_id
            .map_or_else(|| UNKNOWN_INSTALLATION_ID.to_owned(), |id| id.to_string());

        // Values set here take precedence over the `OTEL_EXPORTER_OTLP_*` variables. Headers
        // are the exception, which the client drops instead (see `OwnHeadersOnly`).
        let exporter = LogExporter::builder()
            .with_http()
            .with_endpoint(config.endpoint)
            .with_protocol(Protocol::HttpBinary)
            .with_timeout(EXPORT_TIMEOUT)
            .with_http_client(OwnHeadersOnly::new(
                &default::user_agent(),
                EXPORT_TIMEOUT,
                HeaderMap::new(),
                // Usage reporting must never get in the way of the server, so a failure is
                // only worth a debug line.
                |reason| debug!("usage report not delivered: {reason}"),
            )?)
            .build()?;

        let process_creation_time = config
            .instance_creation_time
            .strftime(TIME_FORMAT)
            .to_string();
        let installation_creation_time = config.installation_creation_time.map(|time| {
            KeyValue::new(
                "mosaicod.installation.creation_time",
                time.strftime(TIME_FORMAT).to_string(),
            )
        });

        // Starts empty, without the default detectors, which read `OTEL_SERVICE_NAME` and
        // `OTEL_RESOURCE_ATTRIBUTES`.
        let resource = Resource::builder_empty()
            .with_attributes([
                KeyValue::new("service.name", default::NAME),
                // OpenTelemetry requires `service.instance.id` to be unique within its
                // namespace, and registry IDs are only unique within an installation.
                KeyValue::new("service.namespace", installation_id.clone()),
                KeyValue::new("service.version", mosaicod_build::VERSION),
                KeyValue::new("mosaicod.edition", config.edition),
                KeyValue::new("service.instance.id", config.instance_id.to_string()),
                KeyValue::new("mosaicod.installation.id", installation_id),
                KeyValue::new("process.creation.time", process_creation_time),
            ])
            .with_attributes(installation_creation_time)
            .build();

        // Every value is set, so that no `OTEL_BLRP_*` variable can change it.
        let batch_config = BatchConfigBuilder::default()
            .with_max_queue_size(OTEL_BLRP_MAX_QUEUE_SIZE_DEFAULT)
            .with_scheduled_delay(OTEL_BLRP_SCHEDULE_DELAY_DEFAULT)
            .with_max_export_batch_size(OTEL_BLRP_MAX_EXPORT_BATCH_SIZE_DEFAULT)
            .build();

        let processor = BatchLogProcessor::builder(exporter)
            .with_batch_config(batch_config)
            .build();

        let provider = SdkLoggerProvider::builder()
            .with_resource(resource)
            .with_log_processor(processor)
            .build();

        Ok(Self {
            inner: Arc::new(Inner {
                logger: provider.logger(SCOPE),
                provider,
            }),
        })
    }

    /// Emits the identity event, which records that this process started.
    pub fn emit_identity_event(&self) {
        let os_name = System::name().ok().map(|name| ("os.name", name.into()));
        let os_version = System::os_version().ok().map(|v| ("os.version", v.into()));

        self.inner.emit(
            IDENTITY_EVENT,
            [
                ("os.type", os_type(std::env::consts::OS).into()),
                ("host.arch", host_arch(std::env::consts::ARCH).into()),
            ]
            .into_iter()
            .chain(os_name)
            .chain(os_version),
        );
    }

    /// Emits the heartbeat event.
    #[inline]
    pub fn emit_heartbeat_event(&self) {
        self.inner.emit(HEARTBEAT_EVENT, []);
    }
}

impl Inner {
    fn emit(
        &self,
        event_name: &'static str,
        attributes: impl IntoIterator<Item = (&'static str, AnyValue)>,
    ) {
        let mut record = self.logger.create_log_record();
        record.set_event_name(event_name);
        record.set_timestamp(SystemTime::now());
        record.set_severity_number(Severity::Info);
        record.add_attributes(attributes);

        self.logger.emit(record);
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.emit(SHUTDOWN_EVENT, []);
        // Sends the event with the rest of the queue. Dropping the provider would shut it
        // down too, but with the SDK's default timeout.
        if let Err(e) = self.provider.shutdown_with_timeout(EXPORT_TIMEOUT) {
            debug!("usage reporting stopped without waiting for every report: {e}");
        }
    }
}

/// The value of `os.type` for `os`, one of the values of [`std::env::consts::OS`]:
/// OpenTelemetry calls macOS `darwin`.
fn os_type(os: &'static str) -> &'static str {
    match os {
        "macos" => "darwin",
        os => os,
    }
}

/// The value of `host.arch` for `arch`, one of the values of [`std::env::consts::ARCH`]:
/// OpenTelemetry calls x86-64 `amd64` and AArch64 `arm64`.
fn host_arch(arch: &'static str) -> &'static str {
    match arch {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        arch => arch,
    }
}
