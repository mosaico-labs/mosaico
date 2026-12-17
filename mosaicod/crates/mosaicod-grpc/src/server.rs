use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::panic::resume_unwind;
use std::sync::Arc;
use std::time::Duration;

use http::{Request, Response};
use mosaicod_config::default;
use mosaicod_core::error::{PublicResult as Result, with_sources};
use mosaicod_db as db;
use mosaicod_ext as ext;
use mosaicod_grpc_common as grpc_common;
use mosaicod_grpc_common::{
    AuthLayer, AuthMiddleware, AuthenticatorFactory, PassthroughAuthenticator,
};
use mosaicod_grpc_flight as grpc_flight;
use mosaicod_hook as hook;
use mosaicod_instance_registry::InstanceHeartbeat;
use mosaicod_store as store;
#[cfg(feature = "usage-reporting")]
use mosaicod_usage as usage;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tonic::body::Body;
use tonic::service::Routes;
use tonic::transport::Server as TonicServer;
use tower::util::BoxCloneServiceLayer;
use tracing::{debug, error, info, warn};

use crate::health;

/// Mosaico server.
/// Handles incoming requests and manages the database and store.
pub struct Server {
    /// Shutdown notifier used to signal server shutdown.
    pub shutdown: grpc_common::ShutdownNotifier,

    pub options: Options,

    /// Store engine.
    store: store::StoreRef,

    /// Database handler.
    db: db::Database,

    /// Whether the drain has started, which makes readiness `NOT_SERVING`.
    draining: Arc<watch::Sender<bool>>,
}

#[derive(Clone)]
pub struct TlsConfig {
    pub certificate_file: std::path::PathBuf,
    pub private_key_file: std::path::PathBuf,
}

/// The gRPC services behind the authentication.
pub type Services = AuthMiddleware<Routes>;

/// A tower layer that another crate adds around the gRPC services with [`Options::layer`].
pub type Layer = BoxCloneServiceLayer<Services, Request<Body>, Response<Body>, Infallible>;

#[derive(Clone)]
pub struct Options {
    pub host: IpAddr,

    /// Default port.
    pub port: u16,

    /// If this option is `Some` the server will try to enable TLS.
    tls: Option<TlsConfig>,

    /// Authenticates the requests. If `None`, requests aren't authenticated and every
    /// request is allowed to do everything.
    authenticator: Option<AuthenticatorFactory>,

    /// Enable gzip encoding in gRPC.
    gzip: bool,

    /// Where the server sends usage events, when usage reporting is on.
    #[cfg(feature = "usage-reporting")]
    usage: Option<usage::UsageReporter>,

    /// Added around the gRPC services, outside the authentication.
    layer: Option<Layer>,

    /// Port on which the health service is also served, alone and without TLS.
    health_port: Option<u16>,

    /// Age after which a connection is closed.
    max_connection_age: Option<Duration>,

    /// Time that the calls in progress get once a connection reaches its maximum age.
    max_connection_age_grace: Option<Duration>,
}

impl Options {
    #[must_use]
    pub fn new(host: IpAddr, port: u16) -> Self {
        Self {
            host,
            port,
            tls: None,
            authenticator: None,
            gzip: false,
            #[cfg(feature = "usage-reporting")]
            usage: None,
            layer: None,
            health_port: None,
            max_connection_age: None,
            max_connection_age_grace: None,
        }
    }

    /// Enable TLS.
    pub fn tls(&mut self, tls: TlsConfig) {
        self.tls = Some(tls);
    }

    /// Enables gzip compression for both incoming and outgoing gRPC messages.
    pub fn gzip(&mut self, enable: bool) {
        self.gzip = enable;
    }

    /// Authenticates the requests with the authenticator built by `factory`.
    pub fn authenticator(&mut self, factory: AuthenticatorFactory) {
        self.authenticator = Some(factory);
    }

    /// Sends usage events through `reporter`.
    #[cfg(feature = "usage-reporting")]
    pub fn usage_reporting(&mut self, reporter: usage::UsageReporter) {
        self.usage = Some(reporter);
    }

    /// Adds `layer` around the gRPC services, outside the authentication.
    pub fn layer(&mut self, layer: Layer) {
        self.layer = Some(layer);
    }

    /// Also serves the health service on `port`, alone and always without TLS, for health
    /// checks that cannot use TLS. The main port serves the health service too, so with
    /// TLS disabled this port is optional: it only keeps the health checks on the same
    /// port whether TLS is enabled or not.
    pub const fn health_port(&mut self, port: u16) {
        self.health_port = Some(port);
    }

    /// Closes every connection once it is `age` old, and gives its calls in progress up
    /// to `grace` to finish, or no limit without one.
    pub fn max_connection_age(&mut self, age: Duration, grace: Option<Duration>) {
        self.max_connection_age = Some(age);
        self.max_connection_age_grace = grace;
    }
}

impl Server {
    /// Creates a new server.
    #[must_use]
    pub fn new(host: IpAddr, port: u16, store: store::StoreRef, db: db::Database) -> Self {
        Self {
            options: Options::new(host, port),
            store,
            db,
            draining: Arc::new(watch::Sender::new(false)),
            shutdown: grpc_common::ShutdownNotifier::default(),
        }
    }

    /// Returns the handle that drains the server on shutdown.
    #[must_use]
    pub fn drain(&self) -> Drain {
        Drain {
            draining: self.draining.clone(),
            shutdown: self.shutdown.clone(),
        }
    }

    /// Start the server and wait for it to finish.
    ///
    /// The `on_start` callback is called once the server has started.
    ///
    /// `instance_id` is this process's entry in the instance registry (see `mosaicod ps`).
    /// The caller registers it before calling this and deregisters it once this returns. In
    /// between, a background task sends its heartbeats until the server shuts down, so that
    /// the entry isn't purged as expired. The heartbeat also drives the readiness health status
    /// (see [`health::READINESS_SERVICE`]).
    ///
    /// # Errors
    ///
    /// Returns an error if the hook dispatcher cannot be started.
    /// Errors from [`serve`] are not returned: they are logged, and the server stops.
    pub fn start_and_wait<F>(
        &mut self,
        rt: &tokio::runtime::Runtime,
        instance_id: i32,
        on_start: F,
    ) -> Result<()>
    where
        F: FnOnce(),
    {
        let shutdown = self.shutdown.clone();

        let opts = self.options.clone();

        let res: Result<()> = rt.block_on(async {
            let server_store = self.store.clone();
            let server_db = self.db.clone();
            let hooks = hook::Dispatcher::spawn(server_db.clone(), shutdown.token())?;

            let heartbeat = InstanceHeartbeat::new(server_db.clone(), instance_id);
            #[cfg(feature = "usage-reporting")]
            let heartbeat = match opts.usage.clone() {
                Some(usage) => heartbeat.on_heartbeat(move || usage.emit_heartbeat_event()),
                None => heartbeat,
            };
            let db_reachable = heartbeat.db_reachable();
            let handle_heartbeat = rt.spawn(heartbeat.run(shutdown.token()));

            let draining = self.draining.subscribe();

            // Create a thread in tokio runtime to handle flight requests
            let handle_flight = rt.spawn(async move {
                debug!("grpc server starting");
                if let Err(err) = serve(
                    server_store,
                    server_db,
                    hooks,
                    opts,
                    db_reachable,
                    draining,
                    Some(shutdown.clone()),
                )
                .await
                {
                    error!("{}", err);
                }

                shutdown.shutdown();
            });

            on_start();

            // Both tasks run until shutdown. If one panics, stop waiting for the other and end the
            // process with the same panic, so that it can be restarted.
            if let Err(e) = tokio::try_join!(handle_flight, handle_heartbeat) {
                resume_unwind(e.into_panic());
            }

            Ok(())
        });

        res?;

        debug!("grpc server stopped");

        Ok(())
    }
}

/// Drains the server on shutdown. See [`Drain::run`].
#[derive(Clone)]
pub struct Drain {
    draining: Arc<watch::Sender<bool>>,
    shutdown: grpc_common::ShutdownNotifier,
}

impl Drain {
    /// Reports the server as not ready at once, so that the load balancer stops sending
    /// it new connections, then stops the server after `delay`. The stop sends `GOAWAY`
    /// on every connection and waits for the calls in progress.
    pub async fn run(self, delay: Duration) {
        self.draining.send_replace(true);
        info!("draining, the server stops in {delay:?}");
        tokio::time::sleep(delay).await;
        self.shutdown.shutdown();
    }

    /// Stops the server without waiting for the end of the delay. The calls in progress
    /// still finish first.
    pub fn stop(&self) {
        self.shutdown.shutdown();
    }
}

/// Creates the gRPC server builder, with the connection age limits and TLS set in `opts`.
fn server_builder(opts: &Options) -> std::result::Result<TonicServer, Box<dyn std::error::Error>> {
    let mut builder = TonicServer::builder();

    if let Some(age) = opts.max_connection_age {
        builder = builder.max_connection_age(age);
    }
    if let Some(grace) = opts.max_connection_age_grace {
        builder = builder.max_connection_age_grace(grace);
    }

    if let Some(tls) = &opts.tls {
        builder = builder.tls_config(ext::tonic::load_tls_config(
            &tls.certificate_file,
            &tls.private_key_file,
        )?)?;
    }

    Ok(builder)
}

/// Configures all gRPC services and start to serve requests.
/// This function is blocking until a shutdown signal is received, if configured.
///
/// `db_reachable` and `draining` drive the readiness health status, see
/// [`health::READINESS_SERVICE`].
///
/// # Errors
///
/// Returns an error if:
///
/// - the flight service cannot be created
/// - the TLS certificate or private key cannot be loaded
/// - the gRPC port or the health port cannot be bound
/// - the gRPC server or the health service fails while serving
pub async fn serve(
    store: store::StoreRef,
    db: db::Database,
    hooks: hook::Dispatcher,
    opts: Options,
    db_reachable: watch::Receiver<bool>,
    draining: watch::Receiver<bool>,
    shutdown: Option<grpc_common::ShutdownNotifier>,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let addr = SocketAddr::new(opts.host, opts.port);

    let grpc_flight_svc = grpc_flight::Service::try_new(store, db.clone(), hooks)?;

    let builder = server_builder(&opts)?;

    let auth_enabled = opts.authenticator.is_some();
    let auth_factory = opts
        .authenticator
        .unwrap_or_else(PassthroughAuthenticator::factory);
    let auth_layer = AuthLayer::new(auth_factory(db.clone()));

    let mut flight_svc =
        arrow_flight::flight_service_server::FlightServiceServer::new(grpc_flight_svc);

    let layer = tower::ServiceBuilder::new()
        .option_layer(opts.layer)
        .layer(auth_layer)
        .into_inner();

    let tls_enabled = opts.tls.is_some();

    if opts.health_port.is_none() && opts.tls.is_some() {
        warn!(
            "TLS is enabled and no health port is set, so health checks that cannot use \
             TLS cannot reach the health service"
        );
    }

    if !tls_enabled {
        warn!("TLS is currently disabled. Traffic is being sent unencrypted.");
    }

    if !auth_enabled {
        warn!("Authentication is currently disabled.");
    } else if !tls_enabled {
        warn!(
            "Authentication is currently enabled but TLS is disabled. Sensitive credential are sent unencrypted and could be intercepted."
        );
    }

    // Decoding is bounded by the user-tunable `grpc_max_decode_message_size`. Encoding is
    // pinned to the fixed absolute ceiling instead of that tunable: since it governs
    // outgoing (retrieval) messages, tying it to a value that can be lowered later
    // would risk making previously-accepted, already-stored data unretrievable.
    flight_svc = flight_svc
        .max_decoding_message_size(default::params().grpc_max_decode_message_size.value)
        .max_encoding_message_size(default::GRPC_MSG_MAX_SIZE_BYTES);

    if opts.gzip {
        flight_svc = flight_svc
            .send_compressed(tonic::codec::CompressionEncoding::Gzip)
            .accept_compressed(tonic::codec::CompressionEncoding::Gzip);
        info!("gzip compression for gRPC requests is enabled");
    }

    let (health, health_svc) = health::Health::start(db_reachable, draining).await;

    let health_server = opts.health_port.map(|port| {
        info!("serving the health service without TLS on port {port}");
        (
            SocketAddr::new(opts.host, port),
            TonicServer::builder().add_service(health_svc.clone()),
        )
    });

    let server = builder
        .layer(layer)
        .add_service(flight_svc)
        .add_service(health_svc);

    // On shutdown, the health service first reports `NOT_SERVING` and ends its `Watch`
    // streams, and only then are both ports stopped: an open `Watch` stream would keep a
    // graceful shutdown waiting forever.
    let stopped = CancellationToken::new();
    let stop = async {
        let Some(shutdown) = shutdown else {
            return std::future::pending().await;
        };
        shutdown.wait_for_shutdown().await;
        debug!("received shutdown notification");
        health.shutdown().await;
        stopped.cancel();
        Ok(())
    };

    let serve_main = async {
        server
            .serve_with_shutdown(addr, stopped.cancelled())
            .await
            .map_err(|e| format!("grpc server on port {}: {}", opts.port, with_sources(&e)))
    };
    let serve_health = async {
        let Some((addr, server)) = health_server else {
            return Ok(());
        };
        server
            .serve_with_shutdown(addr, stopped.cancelled())
            .await
            .map_err(|e| {
                format!(
                    "health service on port {}: {}",
                    addr.port(),
                    with_sources(&e)
                )
            })
    };

    // If one port fails, its error is returned at once and the other port is stopped
    // without a graceful shutdown.
    tokio::try_join!(stop, serve_main, serve_health)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration as StdDuration;

    use mosaicod_core::types::InstanceKind;

    use super::*;

    /// If the flight service fails on its very first attempt to start (e.g. because of an
    /// invalid bind address), `start_and_wait` must still join both the flight and the cleanup
    /// background tasks instead of hanging forever waiting on a shutdown signal that never
    /// comes.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn test_start_and_wait_joins_all_tasks_on_first_failure(pool: db::testing::Pool) {
        // "123.123.123.123" is a valid IP address, but no interface has this IP associated.
        // So `serve()` fails immediately while parsing the bind address.
        let server = spawn_server(&pool, "123.123.123.123", 0, None);

        let completed = tokio::time::timeout(StdDuration::from_secs(60), server.stopped).await;

        assert!(
            completed.is_ok(),
            "start_and_wait() did not return within the timeout: the cleanup background task \
             likely never joined after the flight server failed on its first attempt to start"
        );
        assert_eq!(
            completed
                .unwrap()
                .expect("start_and_wait thread dropped its result"),
            Ok(()),
            "start_and_wait() should return Ok(()) even when the flight server fails to start"
        );

        server
            .thread
            .join()
            .expect("start_and_wait thread panicked");
    }

    /// A server started by [`spawn_server`].
    struct SpawnedServer {
        /// Drains the server.
        drain: Drain,
        /// Receives the result of `start_and_wait` once the server stops.
        stopped: tokio::sync::oneshot::Receiver<std::result::Result<(), String>>,
        /// The thread running the server.
        thread: thread::JoinHandle<()>,
    }

    /// Starts a server on `host` and `port`, and on `health_port` if set, in a new thread
    /// with its own runtime.
    ///
    /// The instance registration and `start_and_wait`'s queries run on that runtime.
    /// `pool`, however, was established under the ambient `#[sqlx::test]` runtime: a
    /// `sqlx::Pool`'s already-open connections are tied to the reactor of whichever runtime
    /// was driving them when they were opened, and can't be safely reused from a different
    /// runtime. So the server gets a fresh pool, opened from within its own runtime.
    fn spawn_server(
        pool: &db::testing::Pool,
        host: &str,
        port: u16,
        health_port: Option<u16>,
    ) -> SpawnedServer {
        // `start_and_wait` reads `default::params()` internally, so it must be initialized first.
        mosaicod_config::testing::load();

        let test_store =
            store::testing::Store::new_random_on_tmp().expect("failed to create test store");
        let connect_options = pool.connect_options();
        let host: IpAddr = host.parse().expect("invalid host");

        let (drain_tx, drain_rx) = mpsc::channel();
        let (stopped_tx, stopped) = tokio::sync::oneshot::channel();
        let thread = thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("failed to build tokio runtime");

            let test_db = rt.block_on(async {
                let fresh_pool = sqlx::postgres::PgPoolOptions::new()
                    .connect_with((*connect_options).clone())
                    .await
                    .expect("failed to open a fresh pool on `rt`");
                db::testing::Database::new(fresh_pool)
            });

            let instance_id = rt
                .block_on(db::instance_registry_create(
                    &mut test_db.connection(),
                    InstanceKind::Server,
                    "test-host",
                    1,
                    0,
                    false,
                ))
                .expect("failed to register the instance")
                .instance_id;

            let mut server = Server::new(host, port, (*test_store).clone(), (*test_db).clone());
            if let Some(health_port) = health_port {
                server.options.health_port(health_port);
            }
            let _ = drain_tx.send(server.drain());

            let result = server.start_and_wait(&rt, instance_id, || {});
            // The receiver may already be gone if the test failed on a timeout.
            let _ = stopped_tx.send(result.map_err(|e| e.to_string()));
        });

        let drain = drain_rx.recv().expect("start_and_wait thread panicked");

        SpawnedServer {
            drain,
            stopped,
            thread,
        }
    }

    /// Returns a port that no process listens on.
    fn free_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("failed to find a free port")
            .port()
    }

    /// Opens a connection to the server, or returns `None` if it is not reachable.
    async fn channel(port: u16) -> Option<tonic::transport::Channel> {
        tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
            .ok()?
            .connect()
            .await
            .ok()
    }

    /// Returns the health status of `service`, or `None` if the server is not reachable.
    async fn health_status(port: u16, service: &str) -> Option<i32> {
        use tonic_health::pb::{HealthCheckRequest, health_client::HealthClient};

        let mut client = HealthClient::new(channel(port).await?);
        let request = HealthCheckRequest {
            service: service.to_owned(),
        };
        Some(client.check(request).await.ok()?.into_inner().status)
    }

    /// Returns the status code of a Flight call.
    async fn flight_code(port: u16) -> tonic::Code {
        use arrow_flight::{Empty, flight_service_client::FlightServiceClient};

        let channel = channel(port)
            .await
            .expect("failed to connect to the flight service");
        let mut client = FlightServiceClient::new(channel);
        match client.list_actions(Empty {}).await {
            Ok(_) => tonic::Code::Ok,
            Err(status) => status.code(),
        }
    }

    /// Waits up to `timeout` for `check` to hold, polling it every 100 ms.
    async fn eventually<F: std::future::Future<Output = bool>>(
        timeout: StdDuration,
        mut check: impl FnMut() -> F,
    ) {
        let deadline = tokio::time::Instant::now() + timeout;
        while !check().await {
            assert!(
                tokio::time::Instant::now() < deadline,
                "condition not met within {timeout:?}"
            );
            tokio::time::sleep(StdDuration::from_millis(100)).await;
        }
    }

    /// Covers the drain that the health probes see, on the main port and on the health
    /// port. The drain reports the server as not ready at once, keeps it alive and serving
    /// during the delay, then stops the server.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    #[cfg_attr(miri, ignore = "Miri doesn't emulate getpwuid_r (sqlx user lookup)")]
    async fn drain_reports_not_ready_then_stops(pool: db::testing::Pool) {
        use health::{LIVENESS_SERVICE, READINESS_SERVICE};
        use tonic_health::ServingStatus;

        const SERVING: Option<i32> = Some(ServingStatus::Serving as i32);
        const NOT_SERVING: Option<i32> = Some(ServingStatus::NotServing as i32);
        const DRAIN_DELAY: StdDuration = StdDuration::from_secs(2);

        let port = free_port();
        let health_port = free_port();
        let server = spawn_server(&pool, "127.0.0.1", port, Some(health_port));

        // Running: alive and ready on both ports.
        for port in [port, health_port] {
            eventually(StdDuration::from_secs(30), async || {
                health_status(port, READINESS_SERVICE).await == SERVING
            })
            .await;
            assert_eq!(health_status(port, LIVENESS_SERVICE).await, SERVING);
        }
        assert_ne!(flight_code(port).await, tonic::Code::Unavailable);

        // Draining: not ready at once, but still alive and serving until the delay ends.
        let drain_started = tokio::time::Instant::now();
        tokio::spawn(server.drain.run(DRAIN_DELAY));
        for port in [port, health_port] {
            eventually(StdDuration::from_secs(1), async || {
                health_status(port, READINESS_SERVICE).await == NOT_SERVING
            })
            .await;
            assert_eq!(health_status(port, LIVENESS_SERVICE).await, SERVING);
        }
        assert_ne!(flight_code(port).await, tonic::Code::Unavailable);

        let stopped = tokio::time::timeout(StdDuration::from_secs(30), server.stopped)
            .await
            .expect("the server did not stop after the drain")
            .expect("start_and_wait thread dropped its result");
        assert_eq!(stopped, Ok(()));
        assert!(drain_started.elapsed() >= DRAIN_DELAY);
        assert_eq!(health_status(port, LIVENESS_SERVICE).await, None);
        assert_eq!(health_status(health_port, LIVENESS_SERVICE).await, None);

        server
            .thread
            .join()
            .expect("start_and_wait thread panicked");
    }
}
