//! The Python class of the client: its connection to the server, and the calls that open, list,
//! query and delete the stored data.

use mosaico_core::{
    Compression, ConnectOptions, Interrupter, Notification, PageStart, SequenceCursor,
    SequenceOrder, SessionLevelErrorPolicy,
};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::errors::{invalid, parse_seconds, sequence_error, to_py};
use crate::query::{self, CatalogEntry, DataEntry, ResponseTopic};
use crate::read::{SequenceHandler, TopicHandler};
use crate::runtime::{ProcessBound, run, wait, wait_closing};
use crate::write::{Opened, opened, user_metadata};

#[pyclass(frozen, module = "mosaicolabs._core")]
pub(crate) struct Client(ProcessBound<mosaico_core::MosaicoClient>);

#[pymethods]
impl Client {
    #[staticmethod]
    #[pyo3(signature = (host, port, timeout, tls = false, tls_cert = None, api_key = None, compression = None, read_window_size = None, max_streams_per_connection = None))]
    #[allow(clippy::too_many_arguments)]
    fn connect(
        py: Python<'_>,
        host: &str,
        port: u16,
        timeout: f64,
        tls: bool,
        tls_cert: Option<&[u8]>,
        api_key: Option<String>,
        compression: Option<&str>,
        read_window_size: Option<i64>,
        max_streams_per_connection: Option<i64>,
    ) -> PyResult<Self> {
        let compression = match compression {
            None => Compression::None,
            Some("lz4") => Compression::Lz4,
            Some("zstd") => Compression::Zstd,
            Some("gzip") => Compression::Gzip,
            Some(other) => {
                return Err(invalid(format!(
                    "compression must be None, 'lz4', 'zstd' or 'gzip', not '{other}'"
                )));
            }
        };
        let mut options = ConnectOptions::new(host, port);
        options.connect_timeout = parse_seconds("timeout", timeout)?;
        options.tls = tls;
        options.tls_cert = tls_cert.map(<[u8]>::to_vec);
        options.api_key = api_key;
        options.compression = compression;
        options.read_window_size = read_window_size
            .map(|bytes| {
                u32::try_from(bytes).map_err(|_| {
                    invalid(format!(
                        "read_window_size must be between 64 KiB and 1 GiB, not {bytes} bytes"
                    ))
                })
            })
            .transpose()?;
        options.max_streams_per_connection = max_streams_per_connection
            .map(|streams| {
                u32::try_from(streams).map_err(|_| {
                    invalid(format!(
                        "max_streams_per_connection must be between 1 and {}, not {streams}",
                        u32::MAX
                    ))
                })
            })
            .transpose()?;
        let client = run(py, mosaico_core::MosaicoClient::connect(options))?;
        Ok(Self(ProcessBound::new(client)))
    }

    #[allow(clippy::type_complexity)]
    fn info(&self) -> PyResult<(String, (u64, u64, u64, Option<String>), (u64, u64, u64))> {
        let info = self.0.get()?.info();
        let semver = &info.semver;
        let config = &info.config;
        Ok((
            info.version.clone(),
            (semver.major, semver.minor, semver.patch, semver.pre.clone()),
            (
                config.grpc_max_decode_message_size,
                config.grpc_max_encode_message_size,
                config.grpc_target_encode_message_size,
            ),
        ))
    }

    #[getter]
    fn max_batch_size_bytes(&self) -> PyResult<u64> {
        Ok(self.0.get()?.info().max_batch_size_bytes())
    }

    fn close(&self) {
        if let Some(client) = self.0.here() {
            client.close();
        }
    }

    fn sequence_handler(&self, py: Python<'_>, name: &str) -> PyResult<SequenceHandler> {
        let client = self.0.get()?;
        let handler = wait(py, client.sequence_handler(name))?.map_err(sequence_error)?;
        Ok(SequenceHandler(ProcessBound::new(handler)))
    }

    fn topic_handler(&self, py: Python<'_>, sequence: &str, topic: &str) -> PyResult<TopicHandler> {
        let client = self.0.get()?;
        let handler = run(py, client.topic_handler(sequence, topic))?;
        Ok(TopicHandler(ProcessBound::new(handler)))
    }

    #[pyo3(signature = (name, metadata, on_error))]
    fn sequence_create(
        &self,
        py: Python<'_>,
        name: &str,
        metadata: Option<&str>,
        on_error: &str,
    ) -> PyResult<Opened> {
        let metadata = user_metadata(metadata)?;
        let client = self.0.get()?;
        let policy = session_policy(on_error)?;
        let created = client.sequence_create(name, metadata.as_ref(), policy);
        opened(py, wait_closing(py, created, &Interrupter::new())?)
    }

    fn sequence_update(&self, py: Python<'_>, name: &str, on_error: &str) -> PyResult<Opened> {
        let client = self.0.get()?;
        let policy = session_policy(on_error)?;
        let updated = client.sequence_update(name, policy);
        opened(py, wait_closing(py, updated, &Interrupter::new())?)
    }

    fn list_sequences(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        let client = self.0.get()?;
        run(py, client.list_sequences())
    }

    #[pyo3(signature = (limit, cursor, order_by))]
    fn list_sequences_page<'py>(
        &self,
        py: Python<'py>,
        limit: u32,
        cursor: Option<&[u8]>,
        order_by: Option<&str>,
    ) -> PyResult<(Vec<String>, Option<Bound<'py, PyBytes>>)> {
        let start = match (cursor, order_by) {
            (Some(cursor), None) => SequenceCursor::from_bytes(cursor).map_err(to_py)?.into(),
            (None, Some("created_at")) => PageStart::First(SequenceOrder::CreatedAt),
            (None, Some("name")) => PageStart::First(SequenceOrder::Name),
            (None, None) => PageStart::default(),
            (Some(_), Some(_)) => {
                return Err(invalid(
                    "order_by can't be set with a cursor, which carries its order",
                ));
            }
            (None, Some(other)) => {
                return Err(invalid(format!(
                    "order_by must be 'created_at' or 'name', not '{other}'"
                )));
            }
        };
        let client = self.0.get()?;
        let page = run(py, client.list_sequences_page(limit, start))?;
        let next_cursor = page
            .next_cursor
            .map(|cursor| PyBytes::new(py, cursor.as_bytes()));
        Ok((page.names, next_cursor))
    }

    #[pyo3(signature = (name, only_if_empty = false))]
    fn sequence_delete(&self, py: Python<'_>, name: &str, only_if_empty: bool) -> PyResult<()> {
        let client = self.0.get()?;
        let deleted = if only_if_empty {
            wait(py, client.sequence_delete_if_empty(name))?
        } else {
            wait(py, client.sequence_delete(name))?
        };
        deleted.map_err(sequence_error)
    }

    fn topic_delete(&self, py: Python<'_>, sequence: &str, topic: &str) -> PyResult<()> {
        let client = self.0.get()?;
        run(py, client.topic_delete(sequence, topic))
    }

    fn sequence_exists(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        let client = self.0.get()?;
        run(py, client.sequence_exists(name))
    }

    fn topic_exists(&self, py: Python<'_>, sequence: &str, topic: &str) -> PyResult<bool> {
        let client = self.0.get()?;
        run(py, client.topic_exists(sequence, topic))
    }

    #[pyo3(signature = (sequence, topic, ontology, timeout = None))]
    fn query(
        &self,
        py: Python<'_>,
        sequence: Option<Vec<CatalogEntry<'_>>>,
        topic: Option<Vec<CatalogEntry<'_>>>,
        ontology: Option<Vec<DataEntry<'_>>>,
        timeout: Option<f64>,
    ) -> PyResult<Vec<(String, Vec<ResponseTopic>)>> {
        let client = self.0.get()?;
        let query = query::build(sequence, topic, ontology)?;
        let limit = query::deadline(timeout)?;
        let response = query::within(py, || "query".to_owned(), limit, client.query(&query))?;
        Ok(response
            .into_iter()
            .map(|item| {
                let sequence = item.sequence_name().to_owned();
                let topics = item.into_topics().into_iter();
                (sequence, topics.map(ResponseTopic::new).collect())
            })
            .collect())
    }

    fn list_sequence_notifications(
        &self,
        py: Python<'_>,
        sequence: &str,
    ) -> PyResult<Vec<NotificationTuple>> {
        let client = self.0.get()?;
        let list = wait(py, client.list_sequence_notifications(sequence))?;
        Ok(list
            .map_err(sequence_error)?
            .into_iter()
            .map(tuple)
            .collect())
    }

    fn clear_sequence_notifications(&self, py: Python<'_>, sequence: &str) -> PyResult<()> {
        let client = self.0.get()?;
        wait(py, client.clear_sequence_notifications(sequence))?.map_err(sequence_error)
    }

    fn list_topic_notifications(
        &self,
        py: Python<'_>,
        sequence: &str,
        topic: &str,
    ) -> PyResult<Vec<NotificationTuple>> {
        let client = self.0.get()?;
        let list = run(py, client.list_topic_notifications(sequence, topic))?;
        Ok(list.into_iter().map(tuple).collect())
    }

    fn clear_topic_notifications(
        &self,
        py: Python<'_>,
        sequence: &str,
        topic: &str,
    ) -> PyResult<()> {
        let client = self.0.get()?;
        run(py, client.clear_topic_notifications(sequence, topic))
    }
}

type NotificationTuple = (String, Option<String>, String, String, i64);

fn tuple(notification: Notification) -> NotificationTuple {
    (
        notification.sequence_name,
        notification.topic_name,
        notification.kind.as_str().to_owned(),
        notification.message,
        notification.created_timestamp.as_ns(),
    )
}

fn session_policy(value: &str) -> PyResult<SessionLevelErrorPolicy> {
    match value {
        "report" => Ok(SessionLevelErrorPolicy::Report),
        "delete" => Ok(SessionLevelErrorPolicy::Delete),
        other => Err(invalid(format!(
            "session error policy must be 'report' or 'delete', not '{other}'"
        ))),
    }
}

/// Demo telemetry: sets the `x-mosaico-trace` header sent with this thread's requests (see
/// `mosaicolabs.telemetry`).
#[pyfunction]
#[pyo3(signature = (value = None))]
pub(crate) fn set_trace_header(value: Option<&str>) -> PyResult<()> {
    mosaico_core::set_trace_header(value).map_err(to_py)
}
