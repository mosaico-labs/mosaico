//! Usage reporting: events that tell Mosaico how mosaicod is used, sent as
//! [OpenTelemetry](https://opentelemetry.io/) log records over
//! [OTLP/HTTP](https://opentelemetry.io/docs/specs/otlp/) to Mosaico's endpoint. Users turn
//! it off with `MOSAICOD_USAGE_REPORTING_ENABLED=false`, or with `enabled = false` under
//! `[usage_reporting]` in the config file: the commands check it before creating a
//! [`UsageReporter`].
//!
//! Every event is one [log record](LogRecord), whose event name says its kind
//! (`mosaicod.identity`, …). Every record carries the installation ID and the instance ID
//! as attributes of its [resource](Resource).
//!
//! It is kept apart from the rest of mosaicod's logging and from any OpenTelemetry setup
//! the customer runs:
//! - only events emitted through [`UsageReporter`] are sent: its
//!   [logger provider](SdkLoggerProvider) is never installed as the global one, and there
//!   is no `tracing` bridge, so none of mosaicod's own log lines can become a usage event;
//! - it doesn't follow the customer's `OTEL_*` variables, so none of their endpoints,
//!   headers, batching or resource attributes reach us: the resource, the
//!   [exporter](LogExporter) and the batch processor are built to ignore them, and the HTTP
//!   client drops the headers those variables add (see the `client` module).
//!
//! Records go through a [batch processor](BatchLogProcessor), which queues them and exports
//! them in batches from a task on mosaicod's Tokio runtime. The queue is bounded and drops
//! records when full, so emitting an event never waits on the network: an unreachable
//! endpoint can only delay shutdown (see [`UsageReporter`]).

// The unit-test build links the dev-dependencies too, which only the integration tests use.
#![cfg_attr(test, allow(unused_crate_dependencies))]

mod error;
pub use error::Error;

mod client;

use std::time::{Duration, SystemTime};

use mosaicod_config::default;
use mosaicod_core::types;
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

/// The OTLP/HTTP URL usage reports are posted to.
///
/// Debug builds report to a local collector instead (see `docker/devel`), so that
/// development runs never mix with the data of real installations.
const ENDPOINT: &str = if cfg!(debug_assertions) {
    "http://localhost:4318/v1/logs"
} else {
    "https://telemetry.mosaico.dev/v1/logs"
};

/// How long exporting one batch may take, retries and connections included.
const EXPORT_TIMEOUT: Duration = Duration::from_secs(10);

/// The [instrumentation scope](opentelemetry::InstrumentationScope) of every usage record:
/// the name of the component that emits them.
const SCOPE: &str = "mosaicod.usage";

/// Event name of the record sent once at startup.
const IDENTITY_EVENT: &str = "mosaicod.identity";

/// The installation ID sent when the real one couldn't be read: the nil UUID, so the
/// attribute is still a valid UUID.
const UNKNOWN_INSTALLATION_ID: &str = "00000000-0000-0000-0000-000000000000";

/// What [`UsageReporter::new`] needs.
pub struct Config {
    /// The OTLP/HTTP URL records are posted to.
    pub endpoint: String,

    /// Shared by every process connected to the same database. `None` when it couldn't be
    /// read: records then carry the nil UUID.
    pub installation_id: Option<types::Uuid>,

    /// This process's entry in the instance registry, as `mosaicod ps` shows it. Unique only
    /// within its installation.
    pub instance_id: i32,
}

impl Config {
    /// Reports to Mosaico's endpoint, or to the local collector in debug builds.
    pub fn new(installation_id: Option<types::Uuid>, instance_id: i32) -> Self {
        Self {
            endpoint: ENDPOINT.to_owned(),
            installation_id,
            instance_id,
        }
    }
}

/// Sends usage events. Cheap to clone: clones share the same queue and exporter.
///
/// Dropping the last clone sends what is still queued, then stops the export task. It
/// blocks until those exports end, at most 10 seconds for each batch of 512 records when
/// the endpoint doesn't answer. Drop it before the runtime, or what is still queued is
/// lost, and never from a current-thread runtime, which the wait would block forever.
#[derive(Clone)]
pub struct UsageReporter {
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
    /// `config.endpoint` isn't a valid URI.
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
            logger: provider.logger(SCOPE),
        })
    }

    /// Emits the identity event, which records that this process started.
    pub fn emit_identity_event(&self) {
        self.emit(IDENTITY_EVENT, []);
    }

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
