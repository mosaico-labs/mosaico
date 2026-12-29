//! A fake server for the tests, which answers each call as the test tells it to.

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use arrow_schema::{DataType, Field, Schema};
use futures::{Stream, StreamExt, TryStreamExt};
use prost::Message as _;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tonic::{Request, Response, Status, Streaming};

use crate::comm::connection::Connection;
use crate::comm::proto;
use crate::ontology::TIMESTAMP_COLUMN;

const LOOKUPS: [&str; 4] = [
    "sequence_info",
    "sequence_metadata",
    "topic_info",
    "topic_metadata",
];

type BoxStream<T> = Pin<Box<dyn Stream<Item = std::result::Result<T, Status>> + Send + 'static>>;

#[derive(Clone)]
pub(crate) enum Reply {
    Bodies(Vec<Vec<u8>>),
    Fail(Vec<Vec<u8>>, Status),
    Refuse(Status),
    Hang,
    Slow(Duration, Vec<Vec<u8>>),
}

#[derive(Clone, Copy)]
enum Put {
    Refuse,
    Stall,
    Accept,
}

type Responder = Box<dyn Fn(&str, &[u8]) -> Reply + Send + Sync>;
type InfoResponder = Box<dyn Fn(&[u8]) -> std::result::Result<FlightInfo, Status> + Send + Sync>;

pub(crate) struct Mock {
    calls: Mutex<Vec<(String, Vec<u8>)>>,
    lookups: Mutex<Vec<(String, Vec<String>)>>,
    active: AtomicUsize,
    pub(crate) peak: AtomicUsize,
    respond: Responder,
    info: Option<InfoResponder>,
    infos: AtomicUsize,
    put: Mutex<Put>,
    rows: AtomicUsize,
    stall_get: AtomicBool,
    info_delay: Mutex<Duration>,
    refusals: Mutex<(usize, usize)>,
    refused: AtomicUsize,
}

impl Mock {
    pub(crate) fn calls(&self) -> Vec<(String, Vec<u8>)> {
        self.calls.lock().unwrap().clone()
    }

    pub(crate) fn actions(&self) -> Vec<String> {
        self.calls().into_iter().map(|(action, _)| action).collect()
    }

    pub(crate) fn lookups(&self) -> Vec<(String, Vec<String>)> {
        self.lookups.lock().unwrap().clone()
    }

    pub(crate) fn infos(&self) -> usize {
        self.infos.load(Ordering::SeqCst)
    }

    pub(crate) fn rows(&self) -> usize {
        self.rows.load(Ordering::SeqCst)
    }

    pub(crate) fn slow_info(&self, delay: Duration) {
        *self.info_delay.lock().unwrap() = delay;
    }

    pub(crate) fn stall_get(&self) {
        self.stall_get.store(true, Ordering::SeqCst);
    }

    pub(crate) fn refuse(&self, connections: usize, after_bytes: usize) {
        *self.refusals.lock().unwrap() = (connections, after_bytes);
    }

    pub(crate) fn refused(&self) -> usize {
        self.refused.load(Ordering::SeqCst)
    }

    fn next_refusal(&self) -> Option<usize> {
        let mut refusals = self.refusals.lock().unwrap();
        refusals.0 = refusals.0.checked_sub(1)?;
        Some(refusals.1)
    }
}

#[derive(Clone)]
struct Service(Arc<Mock>);

fn results(
    bodies: Vec<Vec<u8>>,
) -> impl Iterator<Item = std::result::Result<arrow_flight::Result, Status>> {
    bodies
        .into_iter()
        .map(|body| Ok(arrow_flight::Result::new(body)))
}

#[tonic::async_trait]
impl FlightService for Service {
    type HandshakeStream = BoxStream<HandshakeResponse>;
    type ListFlightsStream = BoxStream<FlightInfo>;
    type DoGetStream = BoxStream<FlightData>;
    type DoPutStream = BoxStream<PutResult>;
    type DoExchangeStream = BoxStream<FlightData>;
    type DoActionStream = BoxStream<arrow_flight::Result>;
    type ListActionsStream = BoxStream<ActionType>;

    async fn handshake(
        &self,
        _: Request<Streaming<HandshakeRequest>>,
    ) -> std::result::Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::unimplemented("handshake"))
    }

    async fn list_flights(
        &self,
        _: Request<Criteria>,
    ) -> std::result::Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented("list_flights"))
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<FlightInfo>, Status> {
        let Some(info) = &self.0.info else {
            return Err(Status::unimplemented("get_flight_info"));
        };
        self.0.infos.fetch_add(1, Ordering::SeqCst);
        let delay = *self.0.info_delay.lock().unwrap();
        if !delay.is_zero() {
            let now = self.0.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.0.peak.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(delay).await;
            self.0.active.fetch_sub(1, Ordering::SeqCst);
        }
        info(&request.into_inner().cmd).map(Response::new)
    }

    async fn poll_flight_info(
        &self,
        _: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("poll_flight_info"))
    }

    async fn get_schema(
        &self,
        _: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<SchemaResult>, Status> {
        Err(Status::unimplemented("get_schema"))
    }

    async fn do_get(
        &self,
        _: Request<Ticket>,
    ) -> std::result::Result<Response<Self::DoGetStream>, Status> {
        if !self.0.stall_get.load(Ordering::SeqCst) {
            return Err(Status::unimplemented("do_get"));
        }
        let schema = Schema::new(vec![Field::new(TIMESTAMP_COLUMN, DataType::Int64, false)]);
        let head = FlightDataEncoderBuilder::new()
            .with_schema(Arc::new(schema))
            .build(futures::stream::empty::<
                std::result::Result<RecordBatch, FlightError>,
            >())
            .map(|data| data.map_err(|e| Status::internal(e.to_string())));
        Ok(Response::new(Box::pin(
            head.chain(futures::stream::pending()),
        )))
    }

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> std::result::Result<Response<Self::DoPutStream>, Status> {
        let put = *self.0.put.lock().unwrap();
        match put {
            Put::Refuse => Err(Status::unimplemented("do_put")),
            Put::Stall => {
                let _unread = request;
                std::future::pending().await
            }
            Put::Accept => {
                let data = request.into_inner().map_err(FlightError::from);
                let mut batches = FlightRecordBatchStream::new_from_flight_data(data);
                while let Some(batch) = batches.next().await {
                    let batch = batch.map_err(|e| Status::internal(e.to_string()))?;
                    self.0.rows.fetch_add(batch.num_rows(), Ordering::SeqCst);
                }
                Ok(Response::new(Box::pin(futures::stream::empty())))
            }
        }
    }

    async fn do_exchange(
        &self,
        _: Request<Streaming<FlightData>>,
    ) -> std::result::Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do_exchange"))
    }

    async fn do_action(
        &self,
        request: Request<Action>,
    ) -> std::result::Result<Response<Self::DoActionStream>, Status> {
        let action = request.into_inner();
        let mock = self.0.clone();
        if LOOKUPS.contains(&action.r#type.as_str()) {
            mock.lookups
                .lock()
                .unwrap()
                .push((action.r#type.clone(), locators(&action.body)));
        } else {
            mock.calls
                .lock()
                .unwrap()
                .push((action.r#type.clone(), action.body.to_vec()));
        }
        let stream: BoxStream<arrow_flight::Result> =
            match (mock.respond)(&action.r#type, &action.body) {
                Reply::Bodies(bodies) => Box::pin(futures::stream::iter(results(bodies))),
                Reply::Fail(bodies, status) => Box::pin(futures::stream::iter(
                    results(bodies).chain(std::iter::once(Err(status))),
                )),
                Reply::Refuse(status) => return Err(status),
                Reply::Hang => Box::pin(futures::stream::pending()),
                Reply::Slow(delay, bodies) => {
                    let now = mock.active.fetch_add(1, Ordering::SeqCst) + 1;
                    mock.peak.fetch_max(now, Ordering::SeqCst);
                    Box::pin(
                        futures::stream::once(async move {
                            tokio::time::sleep(delay).await;
                            mock.active.fetch_sub(1, Ordering::SeqCst);
                        })
                        .flat_map(move |()| futures::stream::iter(results(bodies.clone()))),
                    )
                }
            };
        Ok(Response::new(stream))
    }

    async fn list_actions(
        &self,
        _: Request<Empty>,
    ) -> std::result::Result<Response<Self::ListActionsStream>, Status> {
        Err(Status::unimplemented("list_actions"))
    }
}

pub(crate) async fn serve(
    respond: impl Fn(&str, &[u8]) -> Reply + Send + Sync + 'static,
) -> (Connection, Arc<Mock>) {
    let (port, mock) = spawn_mock(respond).await;
    (Connection::offline_at(1 << 20, port), mock)
}

pub(crate) async fn serve_stalled(
    respond: impl Fn(&str, &[u8]) -> Reply + Send + Sync + 'static,
) -> (Connection, Arc<Mock>) {
    let (connection, mock) = serve(respond).await;
    *mock.put.lock().unwrap() = Put::Stall;
    (connection, mock)
}

pub(crate) async fn serve_uploads(
    respond: impl Fn(&str, &[u8]) -> Reply + Send + Sync + 'static,
) -> (Connection, Arc<Mock>) {
    let (connection, mock) = serve(respond).await;
    *mock.put.lock().unwrap() = Put::Accept;
    (connection, mock)
}

pub(crate) async fn serve_topics(
    topic: impl Fn(&str) -> Option<proto::responses::TopicInfo> + Send + Sync + 'static,
    info: impl Fn(&[u8]) -> std::result::Result<FlightInfo, Status> + Send + Sync + 'static,
) -> (Connection, Arc<Mock>) {
    let (port, mock) = spawn(
        Box::new(move |action, body| match action {
            "topic_info" => topic_infos(body, &topic),
            _ => Reply::Refuse(Status::unimplemented(action.to_owned())),
        }),
        Some(Box::new(info)),
    )
    .await;
    (Connection::offline_at(1 << 20, port), mock)
}

pub(crate) async fn serve_stored(
    completed_at_ns: Option<i64>,
    rows: u64,
) -> (Connection, Arc<Mock>) {
    serve_topics(
        move |_| Some(stored(completed_at_ns, rows)),
        move |cmd| Ok(flight_info(cmd, rows)),
    )
    .await
}

pub(crate) async fn spawn_mock(
    respond: impl Fn(&str, &[u8]) -> Reply + Send + Sync + 'static,
) -> (u16, Arc<Mock>) {
    spawn(Box::new(respond), None).await
}

async fn spawn(respond: Responder, info: Option<InfoResponder>) -> (u16, Arc<Mock>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mock = Arc::new(Mock {
        calls: Mutex::default(),
        lookups: Mutex::default(),
        active: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        respond,
        info,
        infos: AtomicUsize::new(0),
        put: Mutex::new(Put::Refuse),
        rows: AtomicUsize::new(0),
        stall_get: AtomicBool::new(false),
        info_delay: Mutex::new(Duration::ZERO),
        refusals: Mutex::default(),
        refused: AtomicUsize::new(0),
    });
    let accepting = (listener, mock.clone());
    let incoming = futures::stream::unfold(accepting, |(listener, mock)| async move {
        loop {
            let accepted = listener.accept().await.map(|(socket, _)| socket);
            match (accepted, mock.next_refusal()) {
                (Ok(socket), Some(after)) => tokio::spawn(refuse(socket, after, mock.clone())),
                (accepted, _) => return Some((accepted, (listener, mock))),
            };
        }
    });
    let service = FlightServiceServer::new(Service(mock.clone()));
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming),
    );
    (port, mock)
}

async fn refuse(mut socket: TcpStream, after: usize, mock: Arc<Mock>) -> std::io::Result<()> {
    socket.read_exact(&mut [0; 24]).await?;
    socket.write_all(&frame(4, 0, 0, &[])).await?;
    let mut opened = false;
    let mut received = 0;
    while !opened || received < after {
        match read_frame(&mut socket).await? {
            (0, _, _, body) => received += body.len(),
            (1, ..) => opened = true,
            _ => {}
        }
    }
    socket.write_all(&frame(7, 0, 0, &[0; 8])).await?;
    mock.refused.fetch_add(1, Ordering::SeqCst);
    while read_frame(&mut socket).await.is_ok() {}
    Ok(())
}

pub(crate) fn frame(kind: u8, flags: u8, stream: u32, body: &[u8]) -> Vec<u8> {
    let len = u32::try_from(body.len()).unwrap().to_be_bytes();
    let mut out = vec![len[1], len[2], len[3], kind, flags];
    out.extend_from_slice(&stream.to_be_bytes());
    out.extend_from_slice(body);
    out
}

pub(crate) async fn read_frame(socket: &mut TcpStream) -> std::io::Result<(u8, u8, u32, Vec<u8>)> {
    let mut head = [0u8; 9];
    socket.read_exact(&mut head).await?;
    let len = usize::from(head[0]) << 16 | usize::from(head[1]) << 8 | usize::from(head[2]);
    let mut body = vec![0; len];
    socket.read_exact(&mut body).await?;
    let stream = u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7fff_ffff;
    Ok((head[3], head[4], stream, body))
}

pub(crate) fn info_body() -> Vec<u8> {
    proto::responses::ServerInfo {
        version: "0.10.0".to_owned(),
        config: Some(proto::responses::ServerConfig {
            grpc_max_decode_message_size: 1 << 20,
            grpc_max_encode_message_size: 1 << 20,
            ..Default::default()
        }),
        ..Default::default()
    }
    .encode_to_vec()
}

pub(crate) fn locators(body: &[u8]) -> Vec<String> {
    proto::requests::ResourceLocators::decode(body)
        .unwrap()
        .locators
}

pub(crate) fn stored(completed_at_ns: Option<i64>, rows: u64) -> proto::responses::TopicInfo {
    proto::responses::TopicInfo {
        created_at_ns: 1,
        completed_at_ns,
        session_locator: String::new(),
        ontology_tag: "IMU".to_owned(),
        serialization_format: proto::core::Format::Default as i32,
        data_info: Some(proto::responses::TopicDataInfo {
            interval: Some(interval(rows)),
            row_count: rows,
            size_bytes: 1024,
            chunk_count: 1,
        }),
    }
}

pub(crate) fn not_found(locator: &str) -> proto::responses::BatchItemError {
    proto::responses::BatchItemError {
        code: proto::responses::batch_item_error::Code::NotFound.into(),
        message: format!("{locator} not found"),
    }
}

pub(crate) fn topic_infos(
    body: &[u8],
    topic: impl Fn(&str) -> Option<proto::responses::TopicInfo>,
) -> Reply {
    use proto::responses::topic_info_item::Result as Item;
    let items = locators(body)
        .into_iter()
        .map(|locator| {
            let result = match topic(&locator) {
                Some(info) => Item::Info(info),
                None => Item::Error(not_found(&locator)),
            };
            proto::responses::TopicInfoItem {
                locator,
                result: Some(result),
            }
        })
        .collect();
    Reply::Bodies(vec![
        proto::responses::TopicInfoList { items }.encode_to_vec(),
    ])
}

pub(crate) fn sequence_infos(
    body: &[u8],
    sequence: impl Fn(&str) -> Option<proto::responses::SequenceInfo>,
) -> Reply {
    use proto::responses::sequence_info_item::Result as Item;
    let items = locators(body)
        .into_iter()
        .map(|locator| {
            let result = match sequence(&locator) {
                Some(info) => Item::Info(info),
                None => Item::Error(not_found(&locator)),
            };
            proto::responses::SequenceInfoItem {
                locator,
                result: Some(result),
            }
        })
        .collect();
    Reply::Bodies(vec![
        proto::responses::SequenceInfoList { items }.encode_to_vec(),
    ])
}

pub(crate) fn user_metadata(body: &[u8], metadata: impl Fn(&str) -> Option<Vec<u8>>) -> Reply {
    use proto::responses::user_metadata_item::Result as Item;
    let items = locators(body)
        .into_iter()
        .map(|locator| {
            let result = match metadata(&locator) {
                Some(bytes) => Item::UserMetadata(bytes),
                None => Item::Error(not_found(&locator)),
            };
            proto::responses::UserMetadataItem {
                locator,
                result: Some(result),
            }
        })
        .collect();
    Reply::Bodies(vec![
        proto::responses::UserMetadataList { items }.encode_to_vec(),
    ])
}

pub(crate) fn endpoint(locator: &str, rows: u64) -> FlightEndpoint {
    let meta = proto::flight::TopicEndpointAppMetadata {
        locator: locator.to_owned(),
        time_window: Some(proto::flight::TopicTimeWindow {
            interval: Some(interval(rows)),
            row_count: rows,
        }),
        ontology_tag: "IMU".to_owned(),
        serialization_format: proto::core::Format::Default as i32,
    };
    FlightEndpoint::new()
        .with_ticket(Ticket::new(locator.to_owned()))
        .with_app_metadata(meta.encode_to_vec())
}

pub(crate) fn flight_info(cmd: &[u8], rows: u64) -> FlightInfo {
    let cmd = proto::flight::GetFlightInfoCmd::decode(cmd).unwrap();
    FlightInfo::new().with_endpoint(endpoint(&cmd.locator, rows))
}

fn interval(rows: u64) -> proto::time::TimestampRange {
    proto::time::TimestampRange {
        start_ns: Some(1),
        end_ns: Some(rows as i64),
    }
}
