use std::sync::Arc;
use std::time::{Duration, SystemTime};

use mosaicod_config::default;
use opentelemetry::KeyValue;
use opentelemetry::logs::{AnyValue, LogRecord, Logger, LoggerProvider, Severity};
use opentelemetry_otlp::{LogExporter, Protocol, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::log_processor_with_async_runtime::BatchLogProcessor;
use opentelemetry_sdk::logs::{
    BatchConfigBuilder, OTEL_BLRP_MAX_EXPORT_BATCH_SIZE_DEFAULT, OTEL_BLRP_MAX_QUEUE_SIZE_DEFAULT,
    OTEL_BLRP_SCHEDULE_DELAY_DEFAULT, SdkLogger, SdkLoggerProvider,
};
use opentelemetry_sdk::runtime;

use crate::{Config, Error, client};

/// How long exporting one batch may take, retries and connections included.
const EXPORT_TIMEOUT: Duration = Duration::from_secs(10);

/// The [instrumentation scope](opentelemetry::InstrumentationScope) of every usage record:
/// the name of the component that emits them.
const SCOPE: &str = "mosaicod.usage";

/// Event name of the record sent once at startup.
const IDENTITY_EVENT: &str = "mosaicod.identity";

/// Event name of the record sent once when the process stops gracefully.
const SHUTDOWN_EVENT: &str = "mosaicod.shutdown";

/// The installation ID sent when the real one couldn't be read: the nil UUID, so the
/// attribute is still a valid UUID.
const UNKNOWN_INSTALLATION_ID: &str = "00000000-0000-0000-0000-000000000000";

/// Sends usage events. Cheap to clone: clones share the same queue and exporter.
///
/// Dropping the last clone emits the shutdown event, which records that this process is
/// stopping gracefully, sends what is still queued, then stops the export task. It blocks
/// until those exports end, at most 10 seconds for each batch of 512 records when the
/// endpoint doesn't answer. Drop it before the runtime, or what is still queued is lost,
/// and never from a current-thread runtime, which the wait would block forever.
#[derive(Clone)]
pub struct UsageReporter {
    inner: Arc<Inner>,
}

/// What the clones of a [`UsageReporter`] share.
struct Inner {
    /// Holds the only references to the provider, which shuts down when the last one
    /// drops.
    logger: SdkLogger,
}

impl UsageReporter {
    /// Starts the export task on `rt`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::HttpClient`] when the HTTP client can't be built, for example because
    /// none of the system's root certificates can be parsed, and [`Error::Exporter`] when
    /// the exporter can't be built.
    pub fn new(rt: &tokio::runtime::Handle, config: Config) -> Result<Self, Error> {
        let installation_id = config
            .installation_id
            .map_or_else(|| UNKNOWN_INSTALLATION_ID.to_owned(), |id| id.to_string());

        // Values set here take precedence over the `OTEL_EXPORTER_OTLP_*` variables. Headers
        // are the exception, which the client drops instead (see the `client` module).
        let exporter = LogExporter::builder()
            .with_http()
            .with_endpoint(config.endpoint)
            .with_protocol(Protocol::HttpBinary)
            .with_timeout(EXPORT_TIMEOUT)
            .with_http_client(client::OwnHeadersOnly::new(
                &default::user_agent(),
                EXPORT_TIMEOUT,
            )?)
            .build()?;

        // Starts empty, without the default detectors, which read `OTEL_SERVICE_NAME` and
        // `OTEL_RESOURCE_ATTRIBUTES`.
        let resource = Resource::builder_empty()
            .with_attributes([
                KeyValue::new("service.name", default::NAME),
                // OpenTelemetry requires `service.instance.id` to be unique within its
                // namespace, and registry IDs are only unique within an installation.
                KeyValue::new("service.namespace", installation_id.clone()),
                KeyValue::new("service.version", default::version()),
                KeyValue::new("mosaicod.edition", config.edition),
                KeyValue::new("service.instance.id", config.instance_id.to_string()),
                KeyValue::new("mosaicod.installation_id", installation_id),
            ])
            .build();

        // Every value is set, so that no `OTEL_BLRP_*` variable can change it.
        let batch_config = BatchConfigBuilder::default()
            .with_max_queue_size(OTEL_BLRP_MAX_QUEUE_SIZE_DEFAULT)
            .with_scheduled_delay(OTEL_BLRP_SCHEDULE_DELAY_DEFAULT)
            .with_max_export_batch_size(OTEL_BLRP_MAX_EXPORT_BATCH_SIZE_DEFAULT)
            .with_max_export_timeout(EXPORT_TIMEOUT)
            .build();

        let processor = {
            // Building the processor spawns its export task with `tokio::spawn`, which only
            // works on a thread that has entered a runtime: this one enters `rt` until the
            // block ends.
            let _guard = rt.enter();
            BatchLogProcessor::builder(exporter, runtime::Tokio)
                .with_batch_config(batch_config)
                .build()
        };

        let provider = SdkLoggerProvider::builder()
            .with_resource(resource)
            .with_log_processor(processor)
            .build();

        Ok(Self {
            inner: Arc::new(Inner {
                logger: provider.logger(SCOPE),
            }),
        })
    }

    /// Emits the identity event, which records that this process started.
    pub fn emit_identity_event(&self) {
        self.inner.emit(IDENTITY_EVENT, []);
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
        // `logger` drops next, and its provider sends the event with the rest of the queue.
    }
}
