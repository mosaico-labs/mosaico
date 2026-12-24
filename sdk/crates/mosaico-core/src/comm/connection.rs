//! The connection to the server: the options that open it, the calls that it makes, and how the
//! data streams are spread over several gRPC connections.

use std::error::Error as StdError;
use std::ffi::OsString;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::{Action, Criteria, FlightData, FlightDescriptor, FlightInfo, PutResult, Ticket};
use arrow_ipc::CompressionType;
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::Schema;
use futures::Stream;
use hyper_util::client::legacy::connect::dns::GaiResolver;
use prost::Message;
use prost::bytes::Bytes;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::{self, PemObject};
use rustls::{CertificateError, RootCertStore};
use tokio::sync::OnceCell;
use tokio::time::Instant;
use tonic::codec::CompressionEncoding;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use tonic::{Request, Status, Streaming};

use super::action::ActionKind;
use super::proto;
use super::resend::{Upload, resend};
use super::socket::CONNECT_RETRY;
use crate::comm::budget::WriteBudget;
use crate::error::{Error, ErrorKind, Result};
use crate::scope::Scope;

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(60);
const STREAM_WINDOW: u32 = 16 << 20;
const CONNECTION_WINDOW: u32 = i32::MAX as u32;
const READ_WINDOWS: u32 = 1 << 30;
/// Larger frames make small answers wait longer behind downloads, smaller ones make reads slower.
const MAX_FRAME_SIZE: u32 = 128 << 10;
const MIN_STREAM_WINDOW: u32 = 2 << 20;
const MID_STREAM_WINDOW: u32 = 8 << 20;
const LOW_RTT: Duration = Duration::from_millis(2);
const MID_RTT: Duration = Duration::from_millis(10);
const RTT_PROBES: usize = 5;
const MIN_READ_WINDOW: u32 = 64 << 10;
const LANE_STREAMS: usize = 64;
const API_KEY_HEADER: &str = "mosaico-api-key-token";
const TLS_CERT_ENV: &str = "MOSAICO_TLS_CERT_FILE";
const UTF8_BOM: &[u8] = b"\xEF\xBB\xBF";
const API_KEY_ENV: &str = "MOSAICO_API_KEY";

type Client = FlightServiceClient<InterceptedService<Channel, ApiKey>>;

/// The compression of the data exchanged with the server, set in
/// [`compression`](field@ConnectOptions::compression).
///
/// The default is [`Compression::None`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Compression {
    /// No compression.
    #[default]
    None,
    /// LZ4 compression of the Arrow buffers of the data that the client uploads.
    Lz4,
    /// Zstandard compression of the Arrow buffers of the data that the client uploads.
    Zstd,
    /// Gzip compression of every gRPC message that the client sends. The client also accepts
    /// answers compressed with gzip.
    ///
    /// A server that does not accept gzip refuses the connection, and
    /// [`MosaicoClient::connect`](crate::MosaicoClient::connect) then fails with
    /// [`ErrorKind::Server`].
    Gzip,
}

/// The address of a Mosaico server and the options of the connection to it.
///
/// Create it with [`ConnectOptions::new`] or [`ConnectOptions::from_env`], change the options
/// with the builder methods or the public fields, and pass it to
/// [`MosaicoClient::connect`](crate::MosaicoClient::connect). The options are checked there:
/// an invalid value makes it fail with [`ErrorKind::InvalidArgument`] before any request.
///
/// The [`Debug`](std::fmt::Debug) output hides the API key and shows only the length of the
/// certificate.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// use mosaico_core::{Compression, ConnectOptions};
///
/// let options = ConnectOptions::new("mosaico.example.com", 6726)
///     .tls(true)
///     .api_key("my-api-key")
///     .compression(Compression::Zstd)
///     .connect_timeout(Duration::from_secs(10));
/// assert_eq!(options.port, 6726);
/// ```
#[derive(Clone)]
#[non_exhaustive]
pub struct ConnectOptions {
    /// The host name or IPv4 address of the server, such as `localhost`, without a scheme, a port
    /// or a path. IPv6 addresses are not supported.
    ///
    /// With TLS, the server certificate must be valid for this name: it must appear among the
    /// subject alternative names of the certificate.
    pub host: String,
    /// The port of the server, such as `6726`.
    pub port: u16,
    /// Whether to connect with TLS. Defaults to `false`.
    ///
    /// Without a [`tls_cert`](field@Self::tls_cert), the server certificate must be signed by
    /// a certificate authority that the system trusts. A `tls_cert` enables TLS whatever this
    /// field says.
    pub tls: bool,
    /// The PEM certificate of the certificate authority (CA) that signed the server
    /// certificate, or `None` (the default).
    ///
    /// Setting it enables TLS, and the server certificate must then be signed by this CA: the
    /// certificates that the system trusts are not used. It must be the certificate of the CA,
    /// not the certificate of the server.
    ///
    /// It must be in PEM format, a block starting with `-----BEGIN CERTIFICATE-----`.
    /// [`MosaicoClient::connect`](crate::MosaicoClient::connect) fails with
    /// [`ErrorKind::InvalidArgument`], before any request, when the bytes hold a malformed PEM
    /// block or no valid PEM certificate: for example a certificate in DER format, which
    /// `openssl x509 -inform der -in <file> -out <file>.pem` converts to PEM, or a file that
    /// holds only a private key.
    pub tls_cert: Option<Vec<u8>>,
    /// The API key sent with every request, or `None` (the default) to send none.
    ///
    /// It must hold only visible ASCII characters. An empty key counts as `None`.
    pub api_key: Option<String>,
    /// The compression of the data exchanged with the server. Defaults to
    /// [`Compression::None`].
    pub compression: Compression,
    /// How long [`MosaicoClient::connect`](crate::MosaicoClient::connect) waits for the
    /// server. Defaults to 5 seconds.
    ///
    /// While the server cannot be reached, the client retries until this time has passed. It
    /// also bounds every later attempt to open a connection to the server, but not the calls
    /// made after connecting. It must be above zero.
    pub connect_timeout: Duration,
    /// The HTTP/2 flow-control window of each read stream, in bytes, or `None` (the default)
    /// to let the client choose it.
    ///
    /// It must be between 64 KiB and 1 GiB. When the streams of one read would add up to more
    /// than 1 GiB, each gets a smaller window. A small window saves memory and slows down reads
    /// from a distant server. With `None`, the client picks the window from the number of
    /// topics read at once and from the latency to the server.
    pub read_window_size: Option<u32>,
    /// The largest number of long-lived streams (reads, uploads and queries) on one
    /// connection, or `None` (the default) for 64.
    ///
    /// Further streams open more connections. It must be at least 1. The other calls of the
    /// client share the first connection with these streams, so behind a proxy that limits the
    /// streams of one connection, keep this value well below that limit: the default suits a
    /// limit of 100 or more.
    pub max_streams_per_connection: Option<u32>,
}

impl std::fmt::Debug for ConnectOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectOptions")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("tls", &self.tls)
            .field("tls_cert", &self.tls_cert.as_ref().map(Vec::len))
            .field("api_key", &self.api_key.as_ref().map(|_| "***"))
            .field("compression", &self.compression)
            .field("connect_timeout", &self.connect_timeout)
            .field("read_window_size", &self.read_window_size)
            .field(
                "max_streams_per_connection",
                &self.max_streams_per_connection,
            )
            .finish()
    }
}

impl ConnectOptions {
    /// Creates the options for the server at `host` and `port`, with every other option at its
    /// default: no TLS, no API key, no compression, a 5-second connect timeout, and read
    /// windows and stream limits chosen by the client.
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            tls: false,
            tls_cert: None,
            api_key: None,
            compression: Compression::None,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            read_window_size: None,
            max_streams_per_connection: None,
        }
    }

    /// Sets whether to connect with TLS: see the [`tls`](field@Self::tls) field.
    #[must_use]
    pub fn tls(mut self, tls: bool) -> Self {
        self.tls = tls;
        self
    }

    /// Sets the PEM certificate of the certificate authority that signed the server
    /// certificate, which enables TLS: see the [`tls_cert`](field@Self::tls_cert) field.
    ///
    /// The bytes are not checked here: [`MosaicoClient::connect`](crate::MosaicoClient::connect)
    /// refuses them with [`ErrorKind::InvalidArgument`] when they hold a malformed PEM block or
    /// no valid PEM certificate, such as a certificate in DER format.
    #[must_use]
    pub fn tls_cert(mut self, pem: Vec<u8>) -> Self {
        self.tls_cert = Some(pem);
        self
    }

    /// Sets the API key sent with every request: see the [`api_key`](field@Self::api_key)
    /// field.
    #[must_use]
    pub fn api_key(mut self, key: impl Into<String>) -> Self {
        self.api_key = Some(key.into());
        self
    }

    /// Sets the compression of the data exchanged with the server.
    #[must_use]
    pub fn compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    /// Sets how long [`MosaicoClient::connect`](crate::MosaicoClient::connect) waits for the
    /// server: see the [`connect_timeout`](field@Self::connect_timeout) field.
    #[must_use]
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Sets the HTTP/2 window of each read stream, in bytes, instead of letting the client
    /// choose it: see the [`read_window_size`](field@Self::read_window_size) field.
    #[must_use]
    pub fn read_window_size(mut self, bytes: u32) -> Self {
        self.read_window_size = Some(bytes);
        self
    }

    /// Sets the largest number of long-lived streams on one connection: see the
    /// [`max_streams_per_connection`](field@Self::max_streams_per_connection) field.
    #[must_use]
    pub fn max_streams_per_connection(mut self, streams: u32) -> Self {
        self.max_streams_per_connection = Some(streams);
        self
    }

    /// Creates the options for the server at `host` and `port`, with TLS and the API key taken
    /// from the environment.
    ///
    /// - `MOSAICO_TLS_CERT_FILE`, when set, is the path of the PEM certificate of the
    ///   certificate authority that signed the server certificate. The file is read now, and
    ///   TLS is enabled. Its content is checked by
    ///   [`MosaicoClient::connect`](crate::MosaicoClient::connect), as for
    ///   [`tls_cert`](field@Self::tls_cert).
    /// - `MOSAICO_API_KEY`, when set and not empty, is the API key.
    ///
    /// Without these variables, it returns the same options as [`Self::new`].
    ///
    /// # Errors
    ///
    /// [`ErrorKind::InvalidArgument`] when `MOSAICO_TLS_CERT_FILE` is set but empty, when the
    /// file it names cannot be read, or when `MOSAICO_API_KEY` is not valid Unicode. A file
    /// that holds a malformed PEM block or no valid PEM certificate, such as a certificate in
    /// DER format, makes [`MosaicoClient::connect`](crate::MosaicoClient::connect) fail with
    /// [`ErrorKind::InvalidArgument`].
    pub fn from_env(host: impl Into<String>, port: u16) -> Result<Self> {
        Self::new(host, port).with_env(|name| std::env::var_os(name))
    }

    fn with_env(mut self, var: impl Fn(&str) -> Option<OsString>) -> Result<Self> {
        if let Some(path) = var(TLS_CERT_ENV) {
            if path.is_empty() {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    format!("{TLS_CERT_ENV} cannot be empty"),
                ));
            }
            let pem = std::fs::read(&path).map_err(|e| {
                Error::new(
                    ErrorKind::InvalidArgument,
                    format!(
                        "cannot read the tls certificate from {}",
                        path.to_string_lossy()
                    ),
                )
                .with_source(e)
            })?;
            self = self.tls(true).tls_cert(pem);
        }
        if let Some(key) = var(API_KEY_ENV) {
            let key = key.into_string().map_err(|_| {
                Error::new(
                    ErrorKind::InvalidArgument,
                    format!("{API_KEY_ENV} must contain only visible ASCII characters"),
                )
            })?;
            if !key.is_empty() {
                self = self.api_key(key);
            }
        }
        Ok(self)
    }
}

/// The version and the limits of the server, read once when the client connects.
///
/// Returned by [`MosaicoClient::info`](crate::MosaicoClient::info).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ServerInfo {
    /// The version of the server, as text.
    pub version: String,
    /// The version of the server, split into the parts of a semantic version.
    pub semver: SemVerItem,
    /// The message size limits of the server.
    pub config: ServerConfig,
}

/// The semantic version of the server.
///
/// Every part is zero, and [`pre`](field@Self::pre) is `None`, when the server does not report
/// it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SemVerItem {
    /// The major version number.
    pub major: u64,
    /// The minor version number.
    pub minor: u64,
    /// The patch version number.
    pub patch: u64,
    /// The pre-release identifier, such as `rc.1`, or `None` for a release.
    pub pre: Option<String>,
}

/// The message size limits of the server, in bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ServerConfig {
    /// The largest message that the server accepts, in bytes.
    ///
    /// The client never sends a larger message: see [`ServerInfo::max_batch_size_bytes`].
    pub grpc_max_decode_message_size: u64,
    /// The largest message that the server sends, in bytes.
    pub grpc_max_encode_message_size: u64,
    /// The size, in bytes, that the server aims for in the messages it sends when it streams
    /// data.
    pub grpc_target_encode_message_size: u64,
}

impl ServerInfo {
    /// Returns the largest size, in bytes, of one encoded record batch that the client sends.
    ///
    /// It is 10% below [`ServerConfig::grpc_max_decode_message_size`], rounded down. A
    /// [`TopicWriter`](crate::TopicWriter) splits larger batches. A record that alone is larger
    /// than this limit cannot be sent and is dropped.
    /// [`TopicDataWriter::push`](crate::TopicDataWriter::push) and
    /// [`TopicWriter::push_row`](crate::TopicWriter::push_row) check their record when they are
    /// called, and fail with [`ErrorKind::InvalidArgument`] if it is too large. A record found
    /// too large only when the writer encodes it for upload, such as a row of
    /// [`TopicWriter::push_batch`](crate::TopicWriter::push_batch), is dropped without an error
    /// and reported in a notification of the topic. See
    /// [Records too large](crate::TopicWriter#records-too-large).
    #[must_use]
    pub fn max_batch_size_bytes(&self) -> u64 {
        let limit = self.config.grpc_max_decode_message_size;
        limit - limit.div_ceil(10)
    }

    #[cfg(test)]
    pub(crate) fn with_limit(limit: u64) -> Self {
        Self {
            version: String::new(),
            semver: SemVerItem::default(),
            config: ServerConfig {
                grpc_max_decode_message_size: limit,
                grpc_max_encode_message_size: limit,
                grpc_target_encode_message_size: limit,
            },
        }
    }
}

#[derive(Clone)]
struct ApiKey(Option<MetadataValue<Ascii>>);

impl ApiKey {
    fn new(key: Option<&str>) -> Result<Self> {
        let Some(key) = key.filter(|key| !key.is_empty()) else {
            return Ok(Self(None));
        };
        let invalid = || {
            Error::new(
                ErrorKind::InvalidArgument,
                "api_key must contain only visible ASCII characters",
            )
        };
        if !key.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(invalid());
        }
        MetadataValue::try_from(key)
            .map(|value| Self(Some(value)))
            .map_err(|_| invalid())
    }
}

impl Interceptor for ApiKey {
    fn call(&mut self, mut request: Request<()>) -> std::result::Result<Request<()>, Status> {
        if let Some(key) = &self.0 {
            request.metadata_mut().insert(API_KEY_HEADER, key.clone());
        }
        Ok(request)
    }
}

#[derive(Clone)]
pub(crate) struct Connection {
    client: Client,
    info: ServerInfo,
    write_options: IpcWriteOptions,
    scope: Scope,
    budget: Arc<WriteBudget>,
    readers: Arc<Readers>,
    lease: Option<Arc<Lease>>,
}

struct Readers {
    endpoint: Endpoint,
    channel: Channel,
    api_key: ApiKey,
    compression: Compression,
    probe_timeout: Duration,
    fixed_window: Option<u32>,
    max_streams: usize,
    min_window: OnceCell<u32>,
    main: Lane,
    lanes: Mutex<Vec<Lane>>,
}

#[derive(Default)]
struct LaneUse {
    bytes: AtomicU64,
    streams: AtomicUsize,
}

#[derive(Clone)]
struct Lane {
    window: u32,
    client: Client,
    used: Arc<LaneUse>,
}

impl Lane {
    fn new(window: u32, client: Client) -> Self {
        Self {
            window,
            client,
            used: Arc::default(),
        }
    }

    fn has_room(&self, bytes: u64, streams: usize, max_streams: usize) -> bool {
        self.used.bytes.load(Ordering::Acquire) + bytes <= u64::from(READ_WINDOWS)
            && self.used.streams.load(Ordering::Acquire) + streams <= max_streams
    }

    fn lease(&self, bytes: u64, streams: usize) -> Lease {
        self.used.bytes.fetch_add(bytes, Ordering::AcqRel);
        self.used.streams.fetch_add(streams, Ordering::AcqRel);
        Lease {
            used: self.used.clone(),
            bytes,
            streams,
        }
    }
}

pub(crate) struct Lease {
    used: Arc<LaneUse>,
    bytes: u64,
    streams: usize,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.used.bytes.fetch_sub(self.bytes, Ordering::AcqRel);
        self.used.streams.fetch_sub(self.streams, Ordering::AcqRel);
    }
}

impl Connection {
    pub(crate) async fn connect(options: ConnectOptions) -> Result<Self> {
        if options.connect_timeout.is_zero() {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "connect_timeout must be above zero",
            ));
        }
        let api_key = ApiKey::new(options.api_key.as_deref())?;
        let fixed_window = check_read_window(options.read_window_size)?;
        let max_streams = check_max_streams(options.max_streams_per_connection)?;
        let write_options = write_options(options.compression)?;
        let tls = options.tls || options.tls_cert.is_some();
        let scheme = if tls { "https" } else { "http" };
        let address = format!("{scheme}://{}:{}", options.host, options.port);
        let mut endpoint = endpoint(&address, &options)?;
        if tls {
            let config = ClientTlsConfig::new().domain_name(options.host.clone());
            let config = match &options.tls_cert {
                Some(cert) => config.ca_certificate(ca_certificate(cert)?),
                None => config.with_native_roots(),
            };
            endpoint = endpoint.tls_config(config).map_err(|e| {
                Error::new(ErrorKind::InvalidArgument, "invalid TLS configuration").with_source(e)
            })?;
        }
        let endpoint = configure(endpoint, options.connect_timeout, KEEPALIVE_INTERVAL);
        let channel = open_channel(&endpoint);
        let info = wait_for_info(
            &channel,
            &api_key,
            options.compression,
            &address,
            options.connect_timeout,
            options.tls_cert.is_some(),
        )
        .await?;
        let client = flight_client(channel.clone(), &api_key, &info, options.compression);
        let readers = Arc::new(Readers {
            endpoint: endpoint.clone(),
            channel: channel.clone(),
            api_key: api_key.clone(),
            compression: options.compression,
            probe_timeout: options.connect_timeout,
            fixed_window,
            max_streams,
            min_window: OnceCell::new(),
            main: Lane::new(STREAM_WINDOW, client.clone()),
            lanes: Mutex::new(Vec::new()),
        });
        let scope = Scope::root();
        if fixed_window.is_none() {
            let token = scope.token();
            let probe = readers.clone();
            tokio::spawn(async move {
                token.run_until_closed(probe.min_window()).await;
            });
        }
        Ok(Self {
            client,
            budget: Arc::new(WriteBudget::for_server(&info)),
            info,
            write_options,
            scope,
            readers,
            lease: None,
        })
    }

    pub(crate) async fn readers(&self, streams: usize) -> Vec<Connection> {
        if streams == 0 || self.scope.is_closed() {
            return vec![self.clone()];
        }
        let readers = &self.readers;
        let window = match readers.fixed_window {
            Some(window) => fixed_window(streams, window),
            None if streams < 2 => STREAM_WINDOW,
            None => {
                let token = self.scope.token();
                let Some(min) = token.run_until_closed(readers.min_window()).await else {
                    return vec![self.clone()];
                };
                stream_window(streams, min)
            }
        };
        let mut lanes = readers.lanes.lock().unwrap_or_else(PoisonError::into_inner);
        if self.scope.is_closed() {
            return vec![self.clone()];
        }
        let mut groups = Vec::new();
        let mut left = streams;
        while left > 0 {
            let count = left.min(readers.max_streams);
            left -= count;
            let bytes = u64::from(window) * count as u64;
            let lane = self.lane(&mut lanes, Some(window), bytes, count);
            groups.push(self.leased(&lane, bytes, count));
        }
        groups
    }

    pub(crate) async fn reader(&self) -> Connection {
        self.readers(1).await.swap_remove(0)
    }

    pub(crate) fn long_stream(&self) -> Connection {
        if self.scope.is_closed() {
            return self.clone();
        }
        let mut lanes = self
            .readers
            .lanes
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.scope.is_closed() {
            return self.clone();
        }
        let lane = self.lane(&mut lanes, None, 0, 1);
        self.leased(&lane, 0, 1)
    }

    fn lane(&self, lanes: &mut Vec<Lane>, window: Option<u32>, bytes: u64, streams: usize) -> Lane {
        let readers = &self.readers;
        let found = std::iter::once(&readers.main)
            .chain(lanes.iter())
            .find(|lane| {
                window.is_none_or(|window| lane.window == window)
                    && lane.has_room(bytes, streams, readers.max_streams)
            })
            .cloned();
        found.unwrap_or_else(|| {
            let window = window.unwrap_or(STREAM_WINDOW);
            let endpoint = readers.endpoint.clone().initial_stream_window_size(window);
            let client = flight_client(
                open_channel(&endpoint),
                &readers.api_key,
                &self.info,
                readers.compression,
            );
            let lane = Lane::new(window, client);
            lanes.push(lane.clone());
            lane
        })
    }

    fn leased(&self, lane: &Lane, bytes: u64, streams: usize) -> Connection {
        Self {
            client: lane.client.clone(),
            lease: Some(Arc::new(lane.lease(bytes, streams))),
            ..self.clone()
        }
    }

    pub(crate) fn leased_streams(&self) -> usize {
        self.lease.as_ref().map_or(0, |lease| lease.streams)
    }

    pub(crate) fn lease(&self) -> Option<Arc<Lease>> {
        self.lease.clone()
    }

    pub(crate) fn write_budget(&self) -> &Arc<WriteBudget> {
        &self.budget
    }

    pub(crate) fn info(&self) -> &ServerInfo {
        &self.info
    }

    pub(crate) fn write_options(&self) -> &IpcWriteOptions {
        &self.write_options
    }

    pub(crate) fn compresses_buffers(&self) -> bool {
        matches!(
            self.readers.compression,
            Compression::Lz4 | Compression::Zstd
        )
    }

    pub(crate) fn address(&self) -> String {
        self.readers.endpoint.uri().to_string()
    }

    pub(crate) fn scope(&self) -> &Scope {
        &self.scope
    }

    pub(crate) fn close(&self) {
        self.scope.close();
        self.readers
            .lanes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    pub(crate) fn same_client(&self, other: &Connection) -> bool {
        self.scope.same(&other.scope)
    }

    pub(crate) fn ensure_open(&self) -> Result<()> {
        if self.scope.is_closed() {
            return Err(Error::closed("client"));
        }
        Ok(())
    }

    fn call<'a, T: 'a>(
        &'a self,
        call: impl Future<Output = Result<T>> + 'a,
    ) -> impl Future<Output = Result<T>> + 'a {
        let call = Box::pin(call);
        async move {
            self.ensure_open()?;
            self.scope.token().run(call, "client").await
        }
    }

    pub(crate) async fn get_flight_info(&self, descriptor: FlightDescriptor) -> Result<FlightInfo> {
        self.call(resend(|| async {
            self.client
                .clone()
                .get_flight_info(descriptor.clone())
                .await
        }))
        .await
    }

    pub(crate) async fn get_schema(&self, descriptor: FlightDescriptor) -> Result<Schema> {
        let schema = self
            .call(resend(|| async {
                self.client.clone().get_schema(descriptor.clone()).await
            }))
            .await?;
        Schema::try_from(&schema)
            .map_err(|e| Error::new(ErrorKind::Protocol, "invalid schema response").with_source(e))
    }

    pub(crate) async fn do_get(&self, ticket: Ticket) -> Result<Streaming<FlightData>> {
        self.call(resend(|| async {
            self.client.clone().do_get(ticket.clone()).await
        }))
        .await
    }

    pub(crate) async fn do_put(
        &self,
        data: impl Stream<Item = FlightData> + Send + 'static,
    ) -> Result<Streaming<PutResult>> {
        let upload = Upload::new(data);
        self.call(resend(|| async {
            let body = upload.body().ok_or_else(|| {
                Status::unavailable("the connection was closed while data was being sent")
            })?;
            self.client.clone().do_put(body).await
        }))
        .await
    }

    pub(crate) async fn list_flights(&self, criteria: Criteria) -> Result<Vec<FlightInfo>> {
        self.call(async {
            let mut stream =
                resend(|| async { self.client.clone().list_flights(criteria.clone()).await })
                    .await?;
            let mut infos = Vec::new();
            while let Some(info) = stream.message().await.map_err(Error::from_status)? {
                infos.push(info);
            }
            Ok(infos)
        })
        .await
    }

    pub(crate) async fn do_action(&self, action: ActionKind, body: Vec<u8>) -> Result<Vec<Bytes>> {
        self.call(each_body(self.client.clone(), action, body, Ok))
            .await
    }

    pub(crate) async fn do_action_each<T>(
        &self,
        action: ActionKind,
        body: Vec<u8>,
        mut decode: impl FnMut(&[u8]) -> Result<T>,
    ) -> Result<Vec<T>> {
        self.call(each_body(self.client.clone(), action, body, |body| {
            decode(&body)
        }))
        .await
    }

    pub(crate) async fn action<R: Message + Default>(
        &self,
        action: ActionKind,
        request: &impl Message,
    ) -> Result<R> {
        let body = self
            .do_action(action, request.encode_to_vec())
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| Error::new(ErrorKind::Protocol, format!("empty '{action}' response")))?;
        decode_reply(action, body)
    }

    pub(crate) async fn action_or_default<R: Message + Default>(
        &self,
        action: ActionKind,
        request: &impl Message,
    ) -> Result<R> {
        match self
            .do_action(action, request.encode_to_vec())
            .await?
            .into_iter()
            .next()
        {
            Some(body) => decode_reply(action, body),
            None => Ok(R::default()),
        }
    }

    pub(crate) async fn action_empty(
        &self,
        action: ActionKind,
        request: &impl Message,
    ) -> Result<()> {
        self.do_action(action, request.encode_to_vec()).await?;
        Ok(())
    }

    pub(crate) async fn notify_error(
        &self,
        action: ActionKind,
        locator: &str,
        msg: String,
    ) -> Result<()> {
        let request = proto::requests::NotificationCreate {
            locator: locator.to_owned(),
            notification_type: "error".to_owned(),
            msg,
        };
        self.action_empty(action, &request).await
    }
}

impl Readers {
    async fn min_window(&self) -> u32 {
        *self
            .min_window
            .get_or_init(|| async { self.rtt().await.map_or(MID_STREAM_WINDOW, rtt_window) })
            .await
    }

    async fn rtt(&self) -> Option<Duration> {
        let deadline = Instant::now().checked_add(self.probe_timeout)?;
        let mut best: Option<Duration> = None;
        for _ in 0..RTT_PROBES {
            let probe = Box::pin(read_info(&self.channel, &self.api_key, self.compression));
            let started = Instant::now();
            match tokio::time::timeout_at(deadline, probe).await {
                Ok(Ok(_)) => {
                    let rtt = started.elapsed();
                    best = Some(best.map_or(rtt, |best| best.min(rtt)));
                }
                Ok(Err(_)) => {}
                Err(_) => break,
            }
        }
        best
    }
}

fn rtt_window(rtt: Duration) -> u32 {
    if rtt < LOW_RTT {
        MIN_STREAM_WINDOW
    } else if rtt < MID_RTT {
        MID_STREAM_WINDOW
    } else {
        STREAM_WINDOW
    }
}

fn check_read_window(window: Option<u32>) -> Result<Option<u32>> {
    match window {
        Some(bytes) if !(MIN_READ_WINDOW..=READ_WINDOWS).contains(&bytes) => Err(Error::new(
            ErrorKind::InvalidArgument,
            format!("read_window_size must be between 64 KiB and 1 GiB, not {bytes} bytes"),
        )),
        window => Ok(window),
    }
}

fn check_max_streams(streams: Option<u32>) -> Result<usize> {
    match streams {
        None => Ok(LANE_STREAMS),
        Some(0) => Err(Error::new(
            ErrorKind::InvalidArgument,
            "max_streams_per_connection must be at least 1",
        )),
        Some(streams) => Ok(usize::try_from(streams).unwrap_or(usize::MAX)),
    }
}

fn fixed_window(streams: usize, window: u32) -> u32 {
    let streams = u32::try_from(streams.max(1)).unwrap_or(u32::MAX);
    let cap = (READ_WINDOWS / streams).max(1);
    if window <= cap {
        window
    } else {
        1 << cap.ilog2()
    }
}

fn stream_window(streams: usize, min: u32) -> u32 {
    let streams = u32::try_from(streams.max(1)).unwrap_or(u32::MAX);
    let share = (STREAM_WINDOW / streams).max(min);
    let window = share.min(READ_WINDOWS / streams).max(1);
    1 << window.ilog2()
}

fn write_options(compression: Compression) -> Result<IpcWriteOptions> {
    let codec = match compression {
        Compression::None | Compression::Gzip => None,
        Compression::Lz4 => Some(CompressionType::LZ4_FRAME),
        Compression::Zstd => Some(CompressionType::ZSTD),
    };
    IpcWriteOptions::default()
        .try_with_compression(codec)
        .map_err(|e| {
            Error::new(ErrorKind::InvalidArgument, "invalid IPC compression").with_source(e)
        })
}

#[cfg(test)]
impl Connection {
    pub(crate) fn offline(max_message_size: u64) -> Self {
        Self::offline_at(max_message_size, 1)
    }

    pub(crate) fn offline_at(max_message_size: u64, port: u16) -> Self {
        let info = ServerInfo::with_limit(max_message_size);
        let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}")).unwrap();
        let api_key = ApiKey(None);
        let channel = open_channel(&endpoint);
        let client = flight_client(channel.clone(), &api_key, &info, Compression::None);
        Self {
            client: client.clone(),
            budget: Arc::new(WriteBudget::for_server(&info)),
            info,
            write_options: write_options(Compression::None).unwrap(),
            scope: Scope::root(),
            readers: Arc::new(Readers {
                endpoint,
                channel,
                api_key,
                compression: Compression::None,
                probe_timeout: Duration::from_millis(50),
                fixed_window: None,
                max_streams: LANE_STREAMS,
                min_window: OnceCell::new(),
                main: Lane::new(STREAM_WINDOW, client),
                lanes: Mutex::new(Vec::new()),
            }),
            lease: None,
        }
    }

    pub(crate) fn with_fixed_window(self, window: u32) -> Self {
        let mut readers = Arc::into_inner(self.readers).unwrap();
        readers.fixed_window = Some(window);
        Self {
            readers: Arc::new(readers),
            ..self
        }
    }

    pub(crate) fn with_max_streams(self, streams: usize) -> Self {
        let mut readers = Arc::into_inner(self.readers).unwrap();
        readers.max_streams = streams;
        Self {
            readers: Arc::new(readers),
            ..self
        }
    }

    pub(crate) fn with_min_window(self, min: u32) -> Self {
        self.readers.min_window.set(min).unwrap();
        self
    }

    pub(crate) fn reader_windows(&self) -> Vec<u32> {
        let mut windows: Vec<u32> = self
            .readers
            .lanes
            .lock()
            .unwrap()
            .iter()
            .map(|lane| lane.window)
            .collect();
        windows.sort_unstable();
        windows
    }

    pub(crate) fn main_committed(&self) -> u64 {
        self.readers.main.used.bytes.load(Ordering::Acquire)
    }

    pub(crate) fn lane_streams(&self) -> Vec<usize> {
        let lanes = self.readers.lanes.lock().unwrap();
        std::iter::once(&self.readers.main)
            .chain(lanes.iter())
            .map(|lane| lane.used.streams.load(Ordering::Acquire))
            .collect()
    }
}

fn decode_reply<R: Message + Default>(action: ActionKind, body: Bytes) -> Result<R> {
    R::decode(body).map_err(|e| {
        Error::new(ErrorKind::Protocol, format!("invalid '{action}' response")).with_source(e)
    })
}

async fn each_body<T>(
    client: Client,
    action: ActionKind,
    body: Vec<u8>,
    mut each: impl FnMut(Bytes) -> Result<T>,
) -> Result<Vec<T>> {
    let action = Action::new(action.as_str(), body);
    let mut results = resend(|| async { client.clone().do_action(action.clone()).await }).await?;
    let mut items = Vec::new();
    while let Some(result) = results.message().await.map_err(Error::from_status)? {
        items.push(each(result.body)?);
    }
    Ok(items)
}

async fn read_info(
    channel: &Channel,
    api_key: &ApiKey,
    compression: Compression,
) -> Result<ServerInfo> {
    let client = FlightServiceClient::with_interceptor(channel.clone(), api_key.clone());
    let client = compressed(client, compression);
    let body = each_body(client, ActionKind::Info, Vec::new(), Ok)
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| Error::new(ErrorKind::Protocol, "empty info response"))?;
    let info = proto::responses::ServerInfo::decode(body)
        .map_err(|e| Error::new(ErrorKind::Protocol, "invalid info response").with_source(e))?;
    let config = info
        .config
        .ok_or_else(|| Error::new(ErrorKind::Protocol, "info response without server config"))?;
    if config.grpc_max_decode_message_size == 0 || config.grpc_max_encode_message_size == 0 {
        return Err(Error::new(
            ErrorKind::Protocol,
            "info response with a zero message size limit",
        ));
    }
    let semver = info.semver.unwrap_or_default();
    Ok(ServerInfo {
        version: info.version,
        semver: SemVerItem {
            major: semver.major,
            minor: semver.minor,
            patch: semver.patch,
            pre: Some(semver.pre).filter(|pre| !pre.is_empty()),
        },
        config: ServerConfig {
            grpc_max_decode_message_size: config.grpc_max_decode_message_size,
            grpc_max_encode_message_size: config.grpc_max_encode_message_size,
            grpc_target_encode_message_size: config.grpc_target_encode_message_size,
        },
    })
}

async fn wait_for_info(
    channel: &Channel,
    api_key: &ApiKey,
    compression: Compression,
    address: &str,
    timeout: Duration,
    custom_ca: bool,
) -> Result<ServerInfo> {
    let deadline = Instant::now().checked_add(timeout).ok_or_else(|| {
        Error::new(
            ErrorKind::InvalidArgument,
            format!("timeout too large: {timeout:?}"),
        )
    })?;
    let mut last = None;
    loop {
        match tokio::time::timeout_at(deadline, read_info(channel, api_key, compression)).await {
            Ok(Ok(info)) => return Ok(info),
            Ok(Err(e)) if e.kind() == ErrorKind::Connection => {
                if let Some(problem) = invalid_certificate(&e) {
                    let message = match certificate_hint(problem, custom_ca) {
                        Some(hint) => format!("cannot connect to {address}: {hint}"),
                        None => format!("cannot connect to {address}"),
                    };
                    return Err(Error::new(ErrorKind::Connection, message).with_source(e));
                }
                last = Some(e);
            }
            Ok(Err(e)) => return Err(e),
            Err(_) => break,
        }
        if Instant::now() + CONNECT_RETRY >= deadline {
            break;
        }
        tokio::time::sleep(CONNECT_RETRY).await;
    }
    let error = Error::new(
        ErrorKind::Connection,
        format!("cannot connect to {address} within {timeout:?}"),
    );
    Err(match last {
        Some(e) => error.with_source(e),
        None => error,
    })
}

fn invalid_certificate<'a>(error: &'a (dyn StdError + 'static)) -> Option<&'a CertificateError> {
    let mut next = Some(error);
    while let Some(error) = next {
        let tls = error.downcast_ref::<rustls::Error>().or_else(|| {
            error
                .downcast_ref::<std::io::Error>()
                .and_then(std::io::Error::get_ref)
                .and_then(|inner| inner.downcast_ref::<rustls::Error>())
        });
        if let Some(rustls::Error::InvalidCertificate(problem)) = tls {
            return Some(problem);
        }
        next = error.source();
    }
    None
}

fn ca_certificate(pem: &[u8]) -> Result<Certificate> {
    let pem = pem.strip_prefix(UTF8_BOM).unwrap_or(pem);
    check_tls_cert(pem)?;
    Ok(Certificate::from_pem(pem))
}

fn check_tls_cert(pem: &[u8]) -> Result<()> {
    let certificates = CertificateDer::pem_slice_iter(pem)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| tls_cert_error(&pem_problem(&e), false))?;
    if certificates.is_empty() {
        let der = matches!(pem, [0x30, 0x81..=0x84, ..]);
        let labels = pem_labels(pem);
        let problem = if der {
            "it holds no PEM certificate and looks like a DER file".to_owned()
        } else if labels.is_empty() {
            "it holds no PEM certificate".to_owned()
        } else if labels.iter().any(|label| label == "'CERTIFICATE'") {
            "a CERTIFICATE block is malformed".to_owned()
        } else {
            format!(
                "it holds no CERTIFICATE block, only blocks labelled {}, and only CERTIFICATE blocks are read",
                labels.join(", ")
            )
        };
        return Err(tls_cert_error(&problem, der));
    }
    let (valid, _) = RootCertStore::empty().add_parsable_certificates(certificates);
    if valid == 0 {
        return Err(tls_cert_error(
            "no CERTIFICATE block holds a valid X.509 certificate",
            false,
        ));
    }
    Ok(())
}

fn pem_labels(pem: &[u8]) -> Vec<String> {
    let mut labels = Vec::new();
    for line in pem.split(|byte| matches!(byte, b'\n' | b'\r')) {
        let Some(label) = line.strip_prefix(b"-----BEGIN ") else {
            continue;
        };
        let label = format!(
            "'{}'",
            String::from_utf8_lossy(label).trim_end_matches(['-', ' '])
        );
        if !labels.contains(&label) {
            labels.push(label);
        }
    }
    labels
}

fn pem_problem(error: &pem::Error) -> String {
    match error {
        pem::Error::MissingSectionEnd { end_marker } => {
            let label = String::from_utf8_lossy(end_marker);
            format!("its {label} block has no -----END {label}----- line")
        }
        pem::Error::IllegalSectionStart { .. } => "a -----BEGIN line is malformed".to_owned(),
        pem::Error::Base64Decode(_) => "a PEM block is not valid base64".to_owned(),
        other => format!("it is not valid PEM: {other}"),
    }
}

fn tls_cert_error(problem: &str, der: bool) -> Error {
    let convert = if der {
        "; convert a DER file with openssl x509 -inform der -in <file> -out <file>.pem"
    } else {
        ""
    };
    Error::new(
        ErrorKind::InvalidArgument,
        format!(
            "invalid TLS certificate: {problem}; it must be the CA certificate in PEM format, \
             a block starting with -----BEGIN CERTIFICATE-----{convert}"
        ),
    )
}

fn certificate_hint(problem: &CertificateError, custom_ca: bool) -> Option<&'static str> {
    match problem {
        CertificateError::UnknownIssuer if custom_ca => Some(
            "the server certificate is not signed by the given CA certificate; \
             pass the certificate of the CA that signed it, not the server certificate",
        ),
        CertificateError::UnknownIssuer => Some(
            "the server certificate is not signed by a CA trusted by the system; \
             pass the certificate of the CA that signed it, \
             or make the server send its full certificate chain",
        ),
        CertificateError::NotValidForNameContext { presented, .. } if presented.is_empty() => Some(
            "the server certificate has no subjectAltName; \
             the host name is checked against subjectAltName, not against CN",
        ),
        CertificateError::Other(other) if other.to_string() == "CaUsedAsEndEntity" => Some(
            "the server certificate is a CA certificate (CA:TRUE) and cannot identify a server; \
             the server needs a certificate with CA:FALSE",
        ),
        _ => None,
    }
}

fn endpoint(address: &str, options: &ConnectOptions) -> Result<Endpoint> {
    let invalid = || {
        Error::invalid_argument(format!(
            "invalid host '{}': give only a host name or an IPv4 address, such as 'localhost'",
            options.host
        ))
    };
    let endpoint =
        Endpoint::from_shared(address.to_owned()).map_err(|e| invalid().with_source(e))?;
    let uri = endpoint.uri();
    if options.host.is_empty()
        || uri.host() != Some(&options.host)
        || uri.port_u16() != Some(options.port)
    {
        return Err(invalid());
    }
    Ok(endpoint)
}

fn configure(endpoint: Endpoint, connect_timeout: Duration, keepalive: Duration) -> Endpoint {
    endpoint
        .connect_timeout(connect_timeout)
        .http2_keep_alive_interval(keepalive)
        .keep_alive_timeout(KEEPALIVE_TIMEOUT)
        .keep_alive_while_idle(true)
        .initial_stream_window_size(STREAM_WINDOW)
        .initial_connection_window_size(CONNECTION_WINDOW)
        .max_frame_size(MAX_FRAME_SIZE)
        .http2_max_local_error_reset_streams(None)
}

fn to_usize(size: u64) -> usize {
    usize::try_from(size).unwrap_or(usize::MAX)
}

fn open_channel(endpoint: &Endpoint) -> Channel {
    let connector = super::socket::connector(GaiResolver::new(), endpoint.get_connect_timeout());
    endpoint.connect_with_connector_lazy(connector)
}

fn flight_client(
    channel: Channel,
    api_key: &ApiKey,
    info: &ServerInfo,
    compression: Compression,
) -> Client {
    let client = FlightServiceClient::with_interceptor(channel, api_key.clone())
        .max_decoding_message_size(to_usize(info.config.grpc_max_encode_message_size))
        .max_encoding_message_size(to_usize(info.config.grpc_max_decode_message_size));
    compressed(client, compression)
}

fn compressed(client: Client, compression: Compression) -> Client {
    match compression {
        Compression::Gzip => client
            .send_compressed(CompressionEncoding::Gzip)
            .accept_compressed(CompressionEncoding::Gzip),
        Compression::None | Compression::Lz4 | Compression::Zstd => client,
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::*;
    use crate::mock::{Reply, frame, read_frame, spawn_mock};

    fn env(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<OsString> {
        let vars: Vec<(String, OsString)> = vars
            .iter()
            .map(|(name, value)| (name.to_string(), OsString::from(value)))
            .collect();
        move |name| {
            vars.iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.clone())
        }
    }

    #[test]
    fn env_without_vars() {
        let options = ConnectOptions::new("localhost", 6726)
            .with_env(env(&[]))
            .unwrap();
        assert!(!options.tls);
        assert!(options.tls_cert.is_none());
        assert!(options.api_key.is_none());
    }

    #[test]
    fn env_cert_and_key() {
        let path = std::env::temp_dir().join(format!("mosaico-env-{}.pem", std::process::id()));
        std::fs::write(&path, b"pem").unwrap();
        let options = ConnectOptions::new("localhost", 6726)
            .with_env(env(&[
                ("MOSAICO_TLS_CERT_FILE", path.to_str().unwrap()),
                ("MOSAICO_API_KEY", "key"),
            ]))
            .unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(options.tls);
        assert_eq!(options.tls_cert.as_deref(), Some(&b"pem"[..]));
        assert_eq!(options.api_key.as_deref(), Some("key"));
    }

    #[test]
    fn env_empty_values() {
        let options = ConnectOptions::new("localhost", 6726)
            .with_env(env(&[("MOSAICO_API_KEY", "")]))
            .unwrap();
        assert!(options.api_key.is_none());
        let err = ConnectOptions::new("localhost", 6726)
            .with_env(env(&[("MOSAICO_TLS_CERT_FILE", "")]))
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidArgument);
    }

    #[test]
    fn env_missing_cert() {
        let err = ConnectOptions::new("localhost", 6726)
            .with_env(env(&[(
                "MOSAICO_TLS_CERT_FILE",
                "/nonexistent/mosaico.pem",
            )]))
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidArgument);
    }

    #[test]
    fn connect_options_builder() {
        let options = ConnectOptions::new("localhost", 6726)
            .tls(true)
            .tls_cert(b"pem".to_vec())
            .api_key("key")
            .compression(Compression::Zstd)
            .connect_timeout(Duration::from_secs(3))
            .read_window_size(4 << 20)
            .max_streams_per_connection(32);
        assert!(options.tls);
        assert_eq!(options.tls_cert.as_deref(), Some(&b"pem"[..]));
        assert_eq!(options.api_key.as_deref(), Some("key"));
        assert_eq!(options.compression, Compression::Zstd);
        assert_eq!(options.connect_timeout, Duration::from_secs(3));
        assert_eq!(options.read_window_size, Some(4 << 20));
        assert_eq!(options.max_streams_per_connection, Some(32));
    }

    #[test]
    fn debug_hides_api_key() {
        let options = ConnectOptions::new("h", 1)
            .api_key("secret-key")
            .tls_cert(vec![0; 3]);
        let shown = format!("{options:?}");
        assert!(!shown.contains("secret-key"), "{shown}");
        assert!(shown.contains("api_key: Some(\"***\")"), "{shown}");
        assert!(shown.contains("tls_cert: Some(3)"), "{shown}");
    }

    #[test]
    fn rtt_thresholds() {
        let mib = 1 << 20;
        let windows: Vec<u32> = [0.0, 0.18, 1.99, 2.0, 6.0, 9.99, 10.0, 50.0]
            .into_iter()
            .map(|ms| rtt_window(Duration::from_secs_f64(ms / 1e3)))
            .collect();
        assert_eq!(windows, [2, 2, 2, 8, 8, 8, 16, 16].map(|w: u32| w * mib));
    }

    #[test]
    fn window_by_streams() {
        let mib = 1 << 20;
        let windows = |min: u32| -> Vec<u32> {
            [0, 1, 2, 3, 4, 5, 8, 9, 64, 65, 1000]
                .into_iter()
                .map(|k| stream_window(k, min * mib) / mib)
                .collect()
        };
        assert_eq!(windows(2), [16, 16, 8, 4, 4, 2, 2, 2, 2, 2, 1]);
        assert_eq!(windows(8), [16, 16, 8, 8, 8, 8, 8, 8, 8, 8, 1]);
        assert_eq!(windows(16), [16, 16, 16, 16, 16, 16, 16, 16, 16, 8, 1]);
    }

    #[test]
    fn windows_fit_connection() {
        for min in [MIN_STREAM_WINDOW, MID_STREAM_WINDOW, STREAM_WINDOW] {
            for streams in [64, 65, 130, 513, 4096, 65_536] {
                let window = u64::from(stream_window(streams, min));
                assert!(
                    window * streams as u64 <= u64::from(READ_WINDOWS),
                    "{min} {streams}"
                );
            }
        }
        assert_eq!(stream_window(64, STREAM_WINDOW), STREAM_WINDOW);
        assert_eq!(stream_window(130, STREAM_WINDOW), 4 << 20);
    }

    #[tokio::test]
    async fn readers_shared_per_window() {
        let connection = Connection::offline(1 << 20).with_min_window(2 << 20);
        for streams in [1, 2, 3, 4, 5, 9, 2] {
            connection.readers(streams).await;
        }
        assert_eq!(connection.reader_windows(), [2 << 20, 4 << 20, 8 << 20]);
        let copy = connection.clone();
        copy.readers(12).await;
        assert_eq!(connection.reader_windows().len(), 3);
        connection.close();
        assert_eq!(copy.reader_windows(), [] as [u32; 0]);
        copy.readers(4).await;
        assert_eq!(copy.reader_windows(), [] as [u32; 0]);
    }

    #[tokio::test]
    async fn full_connection_opens_another() {
        let connection = Connection::offline(1 << 20).with_min_window(16 << 20);
        let merge = connection.readers(64).await;
        assert_eq!(connection.main_committed(), u64::from(READ_WINDOWS));
        let single = connection.readers(1).await;
        assert_eq!(connection.reader_windows(), [STREAM_WINDOW]);
        drop(merge);
        assert_eq!(connection.main_committed(), 0);
        let again = connection.readers(1).await;
        assert_eq!(connection.main_committed(), u64::from(STREAM_WINDOW));
        assert_eq!(connection.reader_windows(), [STREAM_WINDOW]);
        drop((single, again));
        assert_eq!(connection.main_committed(), 0);
    }

    #[tokio::test]
    async fn high_rtt_main_connection() {
        let connection = Connection::offline(1 << 20).with_min_window(16 << 20);
        connection.readers(8).await;
        assert_eq!(connection.reader_windows(), [] as [u32; 0]);
    }

    #[tokio::test]
    async fn failed_probe_mid_window() {
        let connection = Connection::offline(1 << 20);
        connection.readers(8).await;
        assert_eq!(connection.reader_windows(), [MID_STREAM_WINDOW]);
        assert_eq!(
            connection.readers.min_window.get(),
            Some(&MID_STREAM_WINDOW)
        );
    }

    #[tokio::test]
    async fn zero_timeout_refused() {
        let options = ConnectOptions::new("127.0.0.1", 1).connect_timeout(Duration::ZERO);
        let error = Connection::connect(options).await.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument, "{error}");
    }

    #[test]
    fn plain_hosts_accepted() {
        for host in [
            "localhost",
            "Robot-7.local",
            "mosaico_server",
            "127.0.0.1",
            "[::1]",
        ] {
            let options = ConnectOptions::new(host, 6726);
            endpoint(&format!("http://{host}:6726"), &options).unwrap();
        }
    }

    #[test]
    fn other_hosts_refused() {
        for host in [
            "",
            "http://localhost",
            "localhost/data",
            "localhost:80",
            "user@localhost",
            "localhost?x",
            "my host",
        ] {
            let options = ConnectOptions::new(host, 6726);
            let error = endpoint(&format!("http://{host}:6726"), &options).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidArgument, "{host}: {error}");
            assert!(
                error
                    .to_string()
                    .starts_with(&format!("invalid host '{host}': "))
            );
        }
    }

    #[test]
    fn read_window_bounds() {
        assert_eq!(check_read_window(None).unwrap(), None);
        for bytes in [MIN_READ_WINDOW, 4 << 20, READ_WINDOWS] {
            assert_eq!(check_read_window(Some(bytes)).unwrap(), Some(bytes));
        }
        for bytes in [0, MIN_READ_WINDOW - 1, READ_WINDOWS + 1] {
            let err = check_read_window(Some(bytes)).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidArgument);
        }
    }

    #[test]
    fn fixed_window_cap() {
        let mib = 1 << 20;
        assert_eq!(fixed_window(1, 3 * mib), 3 * mib);
        assert_eq!(fixed_window(16, 4 * mib), 4 * mib);
        assert_eq!(fixed_window(3, READ_WINDOWS), 256 * mib);
        assert_eq!(fixed_window(300, 4 * mib), 2 * mib);
        for streams in [1, 2, 3, 300, 65_536] {
            let window = u64::from(fixed_window(streams, READ_WINDOWS));
            assert!(window * streams as u64 <= u64::from(READ_WINDOWS));
        }
    }

    #[tokio::test]
    async fn fixed_window_lanes() {
        let connection = Connection::offline(1 << 20).with_fixed_window(4 << 20);
        for streams in [1, 2, 8] {
            connection.readers(streams).await;
        }
        assert_eq!(connection.reader_windows(), [4 << 20]);
        assert!(connection.readers.min_window.get().is_none());
        let full = Connection::offline(1 << 20).with_fixed_window(STREAM_WINDOW);
        full.readers(4).await;
        assert_eq!(full.reader_windows(), [] as [u32; 0]);
    }

    #[test]
    fn max_streams_bounds() {
        assert_eq!(check_max_streams(None).unwrap(), LANE_STREAMS);
        assert_eq!(check_max_streams(Some(1)).unwrap(), 1);
        let err = check_max_streams(Some(0)).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidArgument);
    }

    #[tokio::test]
    async fn merge_split_lanes() {
        let connection = Connection::offline(1 << 20).with_fixed_window(2 << 20);
        let groups = connection.readers(150).await;
        let sizes: Vec<usize> = groups.iter().map(Connection::leased_streams).collect();
        assert_eq!(sizes, [64, 64, 22]);
        assert_eq!(connection.lane_streams(), [0, 64, 64, 22]);
        drop(groups);
        assert_eq!(connection.lane_streams(), [0, 0, 0, 0]);
    }

    #[tokio::test]
    async fn writers_spill_lanes() {
        let connection = Connection::offline(1 << 20).with_max_streams(4);
        let single = connection.reader().await;
        let writers: Vec<Connection> = (0..9).map(|_| connection.long_stream()).collect();
        assert_eq!(connection.lane_streams(), [4, 4, 2]);
        assert_eq!(connection.main_committed(), u64::from(STREAM_WINDOW));
        drop(single);
        let again = connection.long_stream();
        assert_eq!(connection.lane_streams(), [4, 4, 2]);
        drop((writers, again));
        assert_eq!(connection.lane_streams(), [0, 0, 0]);
    }

    async fn serve(socket: TcpStream, limit: u32) {
        let mut conn = h2::server::Builder::new()
            .max_concurrent_streams(limit)
            .handshake::<_, bytes::Bytes>(socket)
            .await
            .unwrap();
        while let Some(Ok((request, mut respond))) = conn.accept().await {
            tokio::spawn(async move {
                let response = http::Response::builder()
                    .header("content-type", "application/grpc")
                    .body(())
                    .unwrap();
                if request.uri().path().ends_with("/DoAction") {
                    let mut body = request.into_body();
                    while let Some(Ok(chunk)) = body.data().await {
                        body.flow_control().release_capacity(chunk.len()).unwrap();
                    }
                    let mut send = respond.send_response(response, false).unwrap();
                    let mut trailers = http::HeaderMap::new();
                    trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
                    send.send_trailers(trailers).unwrap();
                } else {
                    respond.send_response(response, false).unwrap();
                    std::future::pending::<()>().await;
                }
            });
        }
    }

    async fn limited_server(listener: TcpListener, limit: u32) {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            tokio::spawn(serve(socket, limit));
        }
    }

    async fn fill_lanes(connection: &Connection) -> Result<usize> {
        connection.do_action(ActionKind::Info, Vec::new()).await?;
        let mut held = Vec::new();
        for _ in 0..20 {
            let writer = connection.long_stream();
            let put = writer.do_put(futures::stream::pending()).await?;
            held.push((writer, Some(put), None));
        }
        for group in connection.readers(20).await {
            for _ in 0..group.leased_streams() {
                let get = group.do_get(Ticket::new("t")).await?;
                held.push((group.clone(), None, Some(get)));
            }
        }
        connection.do_action(ActionKind::Info, Vec::new()).await?;
        Ok(held.len())
    }

    #[tokio::test]
    async fn stream_limit_no_hang() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(limited_server(listener, 8));
        let connection = Connection::offline_at(1 << 20, port)
            .with_max_streams(6)
            .with_min_window(2 << 20);
        let opened = tokio::time::timeout(Duration::from_secs(10), fill_lanes(&connection))
            .await
            .expect("a stream waited for a free slot")
            .unwrap();
        assert_eq!(opened, 40);
        let streams = connection.lane_streams();
        assert!(streams.iter().all(|&n| n <= 6), "{streams:?}");
    }

    #[tokio::test]
    async fn close_cancels_rpc() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(limited_server(listener, 8));
        let connection = Connection::offline_at(1 << 20, port);
        let stuck = connection.clone();
        let call = tokio::spawn(async move {
            stuck
                .get_flight_info(FlightDescriptor::new_cmd(Vec::new()))
                .await
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        connection.close();
        let err = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("close did not cancel the call")
            .unwrap()
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Closed);
    }

    #[tokio::test]
    async fn unsent_actions_retried() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let connection = Connection::offline_at(1 << 20, port);
        let accept = async {
            let (socket, _) = listener.accept().await.unwrap();
            tokio::spawn(serve(socket, 1)).abort_handle()
        };
        let (server, held) = tokio::join!(accept, connection.do_get(Ticket::new("t")));
        let _held = held.unwrap();
        let mut waiting = std::pin::pin!(futures::future::try_join_all(
            (0..2).map(|_| connection.do_action(ActionKind::Info, Vec::new()))
        ));
        let early = tokio::time::timeout(Duration::from_millis(100), &mut waiting).await;
        assert!(early.is_err(), "the actions did not wait for a free stream");
        server.abort();
        tokio::spawn(limited_server(listener, 8));
        tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .expect("an action hung")
            .unwrap();
    }

    #[tokio::test]
    async fn sent_action_not_retried() {
        for goaway in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let connection = Connection::offline_at(1 << 20, port);
            let server = async {
                let mut socket = accept_h2(&listener).await;
                let stream = loop {
                    let (kind, _, stream, _) = read_frame(&mut socket).await.unwrap();
                    if kind == 1 {
                        break stream;
                    }
                };
                if goaway {
                    let last = [stream.to_be_bytes(), [0; 4]].concat();
                    socket.write_all(&frame(7, 0, 0, &last)).await.unwrap();
                }
            };
            let call = connection.do_action(ActionKind::Info, Vec::new());
            let both = async { tokio::join!(server, call) };
            let ((), reply) = tokio::time::timeout(Duration::from_secs(5), both)
                .await
                .expect("the action was sent again");
            let error = reply.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Connection, "{error}");
        }
    }

    async fn call(name: &str, connection: &Connection) -> Result<()> {
        let descriptor = FlightDescriptor::new_cmd(Vec::new());
        let data = futures::stream::iter([FlightData::default()]);
        match name {
            "get_flight_info" => connection.get_flight_info(descriptor).await.map(drop),
            "get_schema" => connection.get_schema(descriptor).await.map(drop),
            "do_get" => connection.do_get(Ticket::new("t")).await.map(drop),
            "do_put" => connection.do_put(data).await.map(drop),
            "list_flights" => connection.list_flights(Criteria::default()).await.map(drop),
            _ => connection
                .do_action(ActionKind::Info, Vec::new())
                .await
                .map(drop),
        }
    }

    #[tokio::test]
    async fn refused_calls_resent() {
        let (port, mock) = spawn_mock(|_, _| Reply::Bodies(Vec::new())).await;
        let calls = [
            "get_flight_info",
            "get_schema",
            "do_get",
            "do_put",
            "list_flights",
            "do_action",
        ];
        for name in calls {
            for (refusals, answered) in [(3, true), (4, false)] {
                mock.refuse(refusals, 0);
                let connection = Connection::offline_at(1 << 20, port);
                let reply = tokio::time::timeout(Duration::from_secs(5), call(name, &connection))
                    .await
                    .expect("a call hung");
                let lost = reply
                    .as_ref()
                    .is_err_and(|error| error.kind() == ErrorKind::Connection);
                assert_eq!(lost, !answered, "{name}, {refusals} refusals: {reply:?}");
            }
        }
    }

    async fn accept_h2(listener: &TcpListener) -> TcpStream {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut preface = [0u8; 24];
        socket.read_exact(&mut preface).await.unwrap();
        socket.write_all(&frame(4, 0, 0, &[])).await.unwrap();
        socket
    }

    fn configured_client(port: u16, keepalive: Duration) -> Client {
        let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}")).unwrap();
        client_at(&configure(endpoint, Duration::from_secs(1), keepalive))
    }

    fn client_at(endpoint: &Endpoint) -> Client {
        flight_client(
            open_channel(endpoint),
            &ApiKey(None),
            &ServerInfo::with_limit(1 << 20),
            Compression::None,
        )
    }

    #[tokio::test]
    async fn silent_server_fails_calls() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let timeout = Duration::from_millis(300);
        for scheme in ["http", "https"] {
            let endpoint = Endpoint::from_shared(format!("{scheme}://127.0.0.1:{port}"))
                .unwrap()
                .tls_config(ClientTlsConfig::new())
                .unwrap();
            let client = client_at(&configure(endpoint, timeout, KEEPALIVE_INTERVAL));
            let calls = futures::future::join_all((0..8).map(|_| {
                let mut client = client.clone();
                async move { client.do_action(Action::new("info", "")).await }
            }));
            let replies = tokio::time::timeout(5 * timeout, calls)
                .await
                .unwrap_or_else(|_| panic!("the {scheme} calls did not fail together"));
            for reply in replies {
                let error = Error::from_status(reply.unwrap_err());
                assert_eq!(error.kind(), ErrorKind::Connection, "{scheme}: {error}");
            }
        }
    }

    async fn count_idle_pings(listener: TcpListener, want: usize) -> usize {
        let mut socket = accept_h2(&listener).await;
        let mut open = 0usize;
        let mut pings = 0;
        while pings < want {
            let Ok((kind, flags, stream, body)) = read_frame(&mut socket).await else {
                break;
            };
            match (kind, flags & 1) {
                (4, 0) => socket.write_all(&frame(4, 1, 0, &[])).await.unwrap(),
                (1, _) => {
                    open += 1;
                    let cancel = 8u32.to_be_bytes();
                    socket
                        .write_all(&frame(3, 0, stream, &cancel))
                        .await
                        .unwrap();
                }
                (6, 0) if open > 0 => {
                    pings += 1;
                    socket.write_all(&frame(6, 1, 0, &body)).await.unwrap();
                }
                _ => {}
            }
        }
        pings
    }

    #[tokio::test]
    async fn idle_keepalive_pings() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(count_idle_pings(listener, 3));
        let mut client = configured_client(port, Duration::from_millis(50));
        let refused = client
            .get_flight_info(FlightDescriptor::new_cmd(Vec::new()))
            .await;
        assert!(refused.is_err());
        let pings = tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pings, 3);
    }

    async fn late_data_server(listener: TcpListener) {
        let mut socket = accept_h2(&listener).await;
        while let Ok((kind, flags, stream, body)) = read_frame(&mut socket).await {
            let message = frame(0, 0, stream, &[0; 5]);
            let reply = match (kind, flags & 1) {
                (1, _) => [frame(1, 4, stream, &[0x88]), message].concat(),
                (3, _) => message.repeat(50),
                (4, 0) => frame(4, 1, 0, &[]),
                (6, 0) => frame(6, 1, 0, &body),
                _ => continue,
            };
            if socket.write_all(&reply).await.is_err() {
                break;
            }
        }
    }

    #[tokio::test]
    async fn late_data_ignored() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(late_data_server(listener));
        let mut client = configured_client(port, KEEPALIVE_INTERVAL);
        let reads = async {
            for _ in 0..200 {
                let mut data = client.do_get(Ticket::new("t")).await?.into_inner();
                data.message().await?;
            }
            Ok::<(), Status>(())
        };
        tokio::time::timeout(Duration::from_secs(10), reads)
            .await
            .expect("the connection was replaced")
            .unwrap();
    }

    async fn narrow_server(listener: TcpListener) {
        let (socket, _) = listener.accept().await.unwrap();
        let (read, mut write) = socket.into_split();
        let (near, far) = tokio::io::duplex(1 << 10);
        let mut link = far.take(1 << 20);
        let serve = async {
            let response = || http::Response::builder().header("content-type", "application/grpc");
            let mut conn = h2::server::handshake(tokio::io::join(read, near))
                .await
                .unwrap();
            let (_get, mut get) = conn.accept().await.unwrap().unwrap();
            let mut download = get
                .send_response(response().body(()).unwrap(), false)
                .unwrap();
            let (_action, mut action) = conn.accept().await.unwrap().unwrap();
            download
                .send_data(bytes::Bytes::from(vec![0; 8 << 20]), false)
                .unwrap();
            let done = response().header("grpc-status", "0").body(()).unwrap();
            action.send_response(done, true).unwrap();
            conn.accept().await;
        };
        let _ = tokio::join!(tokio::io::copy(&mut link, &mut write), serve);
    }

    #[tokio::test]
    async fn call_during_download() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(narrow_server(listener));
        let mut client = configured_client(port, KEEPALIVE_INTERVAL);
        let _download = client.do_get(Ticket::new("t")).await.unwrap();
        let call = client.do_action(Action::new("info", ""));
        tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("the call waited for the download")
            .unwrap();
    }

    #[test]
    fn max_batch_size_bytes() {
        for (limit, want) in [
            (4_194_304, 3_774_873),
            (52_428_800, 47_185_920),
            (536_870_912, 483_183_820),
            (u64::MAX, 16_602_069_666_338_596_453),
        ] {
            let info = ServerInfo::with_limit(limit);
            assert_eq!(info.max_batch_size_bytes(), want, "limit {limit}");
        }
    }

    #[test]
    fn certificate_errors() {
        let failure = |problem: CertificateError| {
            let tls = rustls::Error::InvalidCertificate(problem);
            let io = std::io::Error::new(std::io::ErrorKind::InvalidData, tls);
            Error::from_status(Status::from_error(Box::new(io)))
        };
        let issuer = failure(CertificateError::UnknownIssuer);
        let problem = invalid_certificate(&issuer).unwrap();
        let hint = certificate_hint(problem, true).unwrap();
        assert!(hint.contains("not the server certificate"), "{hint}");
        let hint = certificate_hint(problem, false).unwrap();
        assert!(hint.contains("trusted by the system"), "{hint}");
        let no_names = failure(CertificateError::NotValidForNameContext {
            expected: rustls::pki_types::ServerName::try_from("localhost").unwrap(),
            presented: Vec::new(),
        });
        let hint = certificate_hint(invalid_certificate(&no_names).unwrap(), true).unwrap();
        assert!(hint.contains("subjectAltName"), "{hint}");
        let expired = failure(CertificateError::Expired);
        assert_eq!(
            certificate_hint(invalid_certificate(&expired).unwrap(), true),
            None
        );
        let refused = Error::from_status(Status::unavailable("refused"));
        assert!(invalid_certificate(&refused).is_none());
    }

    const CA_PEM: &str = "-----BEGIN CERTIFICATE-----
MIIBajCCARCgAwIBAgIUJMCzFSsMl95/jyXICU1FEzdgdwIwCgYIKoZIzj0EAwIw
GjEYMBYGA1UEAwwPTW9zYWljbyBUZXN0IENBMCAXDTI2MTIxMDEwMzMzNloYDzIx
MjYxMTE2MTAzMzM2WjAaMRgwFgYDVQQDDA9Nb3NhaWNvIFRlc3QgQ0EwWTATBgcq
hkjOPQIBBggqhkjOPQMBBwNCAAQ199d1rbE8LXOSYWwGyB2k+SYI5wRyjca9L5dN
aK0TkGvLwqa8c2kEcSLhseaX+Wd3imAzDllN6IWd73ikwzQGozIwMDAdBgNVHQ4E
FgQUVZtoanmv9ILi1WsSar1c+GgaV2gwDwYDVR0TAQH/BAUwAwEB/zAKBggqhkjO
PQQDAgNIADBFAiBdbWYp1Z7HcYJp4WfCrJAX8x9VqnJ3DvESWkL2V1vUnQIhAMYc
w0q5gGzzVe5CzCmcayPndWuqf/pRvxTkus2X18G+
-----END CERTIFICATE-----
";

    #[tokio::test]
    async fn non_pem_cert_refused() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let connect = |cert: Vec<u8>| {
            let options = ConnectOptions::new("127.0.0.1", port)
                .tls_cert(cert)
                .connect_timeout(Duration::from_millis(200));
            Connection::connect(options)
        };
        let der = CertificateDer::from_pem_slice(CA_PEM.as_bytes())
            .unwrap()
            .to_vec();
        let key = "-----BEGIN PRIVATE KEY-----\nMIIB\n-----END PRIVATE KEY-----\n";
        let cut: String = CA_PEM.lines().take(5).flat_map(|l| [l, "\n"]).collect();
        let not_x509 = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n";
        let unended = "-----BEGIN CERTIFICATE-----\nMIIB\n-----BEGIN PRIVATE KEY-----\nMIIB\n-----END PRIVATE KEY-----\n";
        let cases = [
            (
                b"not a certificate".to_vec(),
                "it holds no PEM certificate;",
            ),
            (
                b"0 is no certificate".to_vec(),
                "it holds no PEM certificate;",
            ),
            (der, "looks like a DER file"),
            (
                key.as_bytes().to_vec(),
                "only blocks labelled 'PRIVATE KEY', and only CERTIFICATE blocks are read;",
            ),
            (cut.into_bytes(), "no -----END CERTIFICATE----- line"),
            (
                not_x509.as_bytes().to_vec(),
                "no CERTIFICATE block holds a valid X.509",
            ),
            (
                unended.as_bytes().to_vec(),
                "a CERTIFICATE block is malformed;",
            ),
        ];
        for (cert, problem) in cases {
            let error = connect(cert).await.err().unwrap();
            assert_eq!(error.kind(), ErrorKind::InvalidArgument, "{error}");
            let message = error.to_string();
            assert!(message.contains(problem), "{message}");
            assert!(
                message.contains("a block starting with -----BEGIN CERTIFICATE-----"),
                "{message}"
            );
            let convert = "openssl x509 -inform der -in <file> -out <file>.pem";
            assert_eq!(
                message.contains(convert),
                problem.contains("DER"),
                "{message}"
            );
        }
        let error = connect(CA_PEM.as_bytes().to_vec()).await.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::Connection, "{error}");
    }

    #[test]
    fn pem_variants_accepted() {
        let bundle = format!("{CA_PEM}{CA_PEM}");
        let crlf = CA_PEM.replace('\n', "\r\n");
        let around = format!("Bag Attributes\n    friendlyName: ca\n{CA_PEM}trailing text\n");
        for pem in [bundle, crlf, around] {
            assert!(check_tls_cert(pem.as_bytes()).is_ok(), "{pem}");
        }
    }

    #[test]
    fn bom_cert_accepted() {
        let bom = [UTF8_BOM, CA_PEM.as_bytes()].concat();
        let certificate = ca_certificate(&bom).unwrap();
        assert_eq!(certificate.get_ref(), CA_PEM.as_bytes());
    }

    #[test]
    fn other_labels_named() {
        for label in ["TRUSTED CERTIFICATE", "X509 CERTIFICATE"] {
            let pem = CA_PEM
                .replace("BEGIN CERTIFICATE", &format!("BEGIN {label}"))
                .replace("END CERTIFICATE", &format!("END {label}"));
            let error = ca_certificate(pem.as_bytes()).err().unwrap();
            assert_eq!(error.kind(), ErrorKind::InvalidArgument, "{error}");
            let message = error.to_string();
            let named =
                format!("only blocks labelled '{label}', and only CERTIFICATE blocks are read;");
            assert!(message.contains(&named), "{message}");
        }
    }

    #[tokio::test]
    async fn env_cert_checked() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let path = std::env::temp_dir().join(format!("mosaico-der-{}.cer", std::process::id()));
        let der = CertificateDer::from_pem_slice(CA_PEM.as_bytes()).unwrap();
        std::fs::write(&path, der.as_ref()).unwrap();
        let options = ConnectOptions::new("127.0.0.1", port)
            .with_env(env(&[("MOSAICO_TLS_CERT_FILE", path.to_str().unwrap())]))
            .map(|options| options.connect_timeout(Duration::from_millis(200)));
        std::fs::remove_file(&path).unwrap();
        let error = Connection::connect(options.unwrap()).await.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument, "{error}");
        assert!(
            error.to_string().contains("looks like a DER file"),
            "{error}"
        );
    }
}
