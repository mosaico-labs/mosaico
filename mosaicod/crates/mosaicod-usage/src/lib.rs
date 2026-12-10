//! Usage reporting: events that tell Mosaico how mosaicod is used, sent as
//! [OpenTelemetry](https://opentelemetry.io/) log records over
//! [OTLP/HTTP](https://opentelemetry.io/docs/specs/otlp/) to Mosaico's endpoint, or to the
//! one users set with `MOSAICOD_USAGE_REPORTING_ENDPOINT`. Users turn it off with
//! `MOSAICOD_USAGE_REPORTING_ENABLED=false`, or with `enabled = false` under
//! `[usage_reporting]` in the config file: the commands check it before creating a
//! [`UsageReporter`].
//!
//! Every event is one [log record], whose event name says its kind
//! (`mosaicod.identity`, …). Every record carries the edition, the installation ID and the
//! instance ID as attributes of its [resource].
//!
//! It is kept apart from the rest of mosaicod's logging and from any OpenTelemetry setup
//! the customer runs:
//! - only events emitted through [`UsageReporter`] are sent: its [logger provider] is never
//!   installed as the global one, and there is no `tracing` bridge, so none of mosaicod's
//!   own log lines can become a usage event;
//! - it doesn't follow the customer's `OTEL_*` variables, so none of their endpoints,
//!   headers, batching or resource attributes reach us: the resource, the [exporter] and
//!   the batch processor are built to ignore them, and the HTTP client drops the headers
//!   those variables add (see the `client` module).
//!
//! Records go through a [batch processor], which queues them and exports them in batches
//! from a task on mosaicod's Tokio runtime. The queue is bounded and drops records when
//! full, so emitting an event never waits on the network: an unreachable endpoint can only
//! delay shutdown (see [`UsageReporter`]).
//!
//! [log record]: opentelemetry::logs::LogRecord
//! [resource]: opentelemetry_sdk::Resource
//! [logger provider]: opentelemetry_sdk::logs::SdkLoggerProvider
//! [exporter]: opentelemetry_otlp::LogExporter
//! [batch processor]: opentelemetry_sdk::logs::log_processor_with_async_runtime::BatchLogProcessor

// The unit-test build links the dev-dependencies too, which only the integration tests use.
#![cfg_attr(test, allow(unused_crate_dependencies))]

mod config;
pub use config::Config;

mod reporter;
pub use reporter::UsageReporter;

mod error;
pub use error::Error;

mod client;
