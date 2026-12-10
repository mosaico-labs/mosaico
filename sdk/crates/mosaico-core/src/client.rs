use crate::comm::action::ActionKind;
use crate::comm::connection::{ConnectOptions, Connection, ServerInfo};
use crate::comm::proto;
use crate::error::{Error, ErrorKind, Result};
use crate::listing::{self, PageStart, SequenceNames, SequenceOrder, SequencePage};
use crate::locator::{self, sequence_name};
use crate::metadata::UserMetadata;
use crate::query::{Query, QueryResponse};
use crate::read::sequence::SequenceHandler;
use crate::read::topic::{TopicHandler, flight_info};
use crate::time::Timestamp;
use crate::write::sequence::SequenceWriter;
use crate::write::session::SessionLevelErrorPolicy;

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum NotificationType {
    Error,
    Other(String),
}

impl NotificationType {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Error => "error",
            Self::Other(kind) => kind,
        }
    }

    fn from_wire(kind: String) -> Self {
        match kind.as_str() {
            "error" => Self::Error,
            _ => Self::Other(kind),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Notification {
    pub sequence_name: String,
    pub topic_name: Option<String>,
    pub kind: NotificationType,
    pub message: String,
    pub created_timestamp: Timestamp,
}

impl Notification {
    fn from_proto(item: proto::responses::NotificationItem) -> Result<Self> {
        let name = item.name.trim_matches('/');
        let (sequence_name, topic_name) = match name.split_once('/') {
            Some((sequence, topic)) => (sequence.to_owned(), Some(locator::topic_name(topic))),
            None => (name.to_owned(), None),
        };
        let created_timestamp = Timestamp::parse_utc(&item.created_datetime).ok_or_else(|| {
            Error::new(
                ErrorKind::Protocol,
                format!(
                    "notification of '{name}': invalid time '{}'",
                    item.created_datetime
                ),
            )
        })?;
        Ok(Self {
            sequence_name,
            topic_name,
            kind: NotificationType::from_wire(item.notification_type),
            message: item.msg,
            created_timestamp,
        })
    }
}

#[derive(Clone)]
pub struct MosaicoClient {
    connection: Connection,
}

impl std::fmt::Debug for MosaicoClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MosaicoClient")
            .field("address", &self.connection.address())
            .field("closed", &self.connection.scope().is_closed())
            .finish_non_exhaustive()
    }
}

impl MosaicoClient {
    pub async fn connect(options: ConnectOptions) -> Result<Self> {
        let connection = Connection::connect(options).await?;
        Ok(Self { connection })
    }

    pub fn info(&self) -> &ServerInfo {
        self.connection.info()
    }

    pub fn close(&self) {
        self.connection.close();
    }

    pub async fn sequence_handler(&self, sequence_name: &str) -> Result<SequenceHandler> {
        SequenceHandler::open(&self.connection, sequence_name).await
    }

    pub async fn topic_handler(
        &self,
        sequence_name: &str,
        topic_name: &str,
    ) -> Result<TopicHandler> {
        TopicHandler::open(&self.connection, sequence_name, topic_name).await
    }

    pub async fn sequence_create(
        &self,
        sequence_name: &str,
        metadata: Option<&UserMetadata>,
        on_error: SessionLevelErrorPolicy,
    ) -> Result<SequenceWriter> {
        SequenceWriter::create(&self.connection, sequence_name, metadata, on_error).await
    }

    pub async fn sequence_update(
        &self,
        sequence_name: &str,
        on_error: SessionLevelErrorPolicy,
    ) -> Result<SequenceWriter> {
        SequenceWriter::update(&self.connection, sequence_name, on_error).await
    }

    pub async fn list_sequences(&self) -> Result<Vec<String>> {
        Ok(self
            .list_sequences_page(0, SequenceOrder::CreatedAt)
            .await?
            .names)
    }

    pub async fn list_sequences_page(
        &self,
        limit: u32,
        start: impl Into<PageStart>,
    ) -> Result<SequencePage> {
        let criteria = listing::criteria(limit, &start.into());
        let infos = self.connection.list_flights(criteria).await?;
        listing::page_from_infos(infos, limit)
    }

    pub fn iter_sequences(&self, page_size: u32, order_by: SequenceOrder) -> SequenceNames {
        SequenceNames::new(self.clone(), page_size, order_by)
    }

    pub async fn sequence_delete(&self, sequence_name: &str) -> Result<()> {
        let request = sequence_locator(sequence_name)?;
        self.connection
            .action_empty(ActionKind::SequenceDelete, &request)
            .await
            .map_err(|e| not_found(e, "sequence", &request))
    }

    pub async fn session_delete(&self, locator: &str) -> Result<()> {
        let request = proto::requests::ResourceLocator {
            locator: locator.to_owned(),
        };
        self.connection
            .action_empty(ActionKind::SessionDelete, &request)
            .await
            .map_err(|e| e.or_not_found(|| format!("session '{locator}' not found")))
    }

    pub async fn query(&self, query: &Query) -> Result<QueryResponse> {
        QueryResponse::run(&self.connection, query).await
    }

    pub async fn sequence_exists(&self, sequence_name: &str) -> Result<bool> {
        let Ok(locator) = locator::sequence_name(sequence_name) else {
            return Ok(false);
        };
        exists(&self.connection, locator).await
    }

    pub async fn topic_exists(&self, sequence_name: &str, topic_name: &str) -> Result<bool> {
        let Ok(locator) = locator::topic_locator(sequence_name, topic_name) else {
            return Ok(false);
        };
        exists(&self.connection, &locator).await
    }

    pub async fn list_sequence_notifications(
        &self,
        sequence_name: &str,
    ) -> Result<Vec<Notification>> {
        let request = sequence_locator(sequence_name)?;
        self.notifications(ActionKind::SequenceNotificationList, &request, "sequence")
            .await
    }

    pub async fn clear_sequence_notifications(&self, sequence_name: &str) -> Result<()> {
        let request = sequence_locator(sequence_name)?;
        self.purge(ActionKind::SequenceNotificationPurge, &request, "sequence")
            .await
    }

    pub async fn list_topic_notifications(
        &self,
        sequence_name: &str,
        topic_name: &str,
    ) -> Result<Vec<Notification>> {
        let request = topic_locator(sequence_name, topic_name)?;
        self.notifications(ActionKind::TopicNotificationList, &request, "topic")
            .await
    }

    pub async fn clear_topic_notifications(
        &self,
        sequence_name: &str,
        topic_name: &str,
    ) -> Result<()> {
        let request = topic_locator(sequence_name, topic_name)?;
        self.purge(ActionKind::TopicNotificationPurge, &request, "topic")
            .await
    }

    async fn notifications(
        &self,
        action: ActionKind,
        request: &proto::requests::ResourceLocator,
        kind: &str,
    ) -> Result<Vec<Notification>> {
        let list: proto::responses::NotificationList = self
            .connection
            .action(action, request)
            .await
            .map_err(|e| not_found(e, kind, request))?;
        list.notifications
            .into_iter()
            .map(Notification::from_proto)
            .collect()
    }

    async fn purge(
        &self,
        action: ActionKind,
        request: &proto::requests::ResourceLocator,
        kind: &str,
    ) -> Result<()> {
        self.connection
            .action_empty(action, request)
            .await
            .map_err(|e| not_found(e, kind, request))
    }
}

fn not_found(error: Error, kind: &str, request: &proto::requests::ResourceLocator) -> Error {
    error.or_not_found(|| format!("{kind} '{}' not found", request.locator))
}

fn sequence_locator(name: &str) -> Result<proto::requests::ResourceLocator> {
    Ok(proto::requests::ResourceLocator {
        locator: sequence_name(name)?.to_owned(),
    })
}

fn topic_locator(sequence: &str, topic: &str) -> Result<proto::requests::ResourceLocator> {
    Ok(proto::requests::ResourceLocator {
        locator: locator::topic_locator(sequence, topic)?,
    })
}

async fn exists(connection: &Connection, locator: &str) -> Result<bool> {
    match flight_info(connection, locator, None).await {
        Ok(_) => Ok(true),
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::NotFound | ErrorKind::InvalidArgument
            ) =>
        {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use arrow_flight::{FlightEndpoint, FlightInfo};
    use prost::Message;
    use tonic::Status;

    use super::*;
    use crate::mock::{Reply, info_body, spawn_mock, spawn_mock_info};

    fn item(name: &str, kind: &str, time: &str) -> proto::responses::NotificationItem {
        proto::responses::NotificationItem {
            name: name.to_owned(),
            notification_type: kind.to_owned(),
            msg: "failed".to_owned(),
            created_datetime: time.to_owned(),
        }
    }

    #[test]
    fn notification_typed() {
        let note =
            Notification::from_proto(item("/seq/imu", "error", "2026-11-30 13:56 UTC")).unwrap();
        assert_eq!(note.sequence_name, "seq");
        assert_eq!(note.topic_name.as_deref(), Some("/imu"));
        assert_eq!(note.kind, NotificationType::Error);
        assert_eq!(
            note.created_timestamp,
            Timestamp::from_ns(1_796_046_960_000_000_000)
        );
        let other =
            Notification::from_proto(item("seq", "warning", "2026-11-30 13:56 UTC")).unwrap();
        assert_eq!(other.kind, NotificationType::Other("warning".to_owned()));
        assert_eq!(other.kind.as_str(), "warning");
        let error = Notification::from_proto(item("seq", "error", "yesterday")).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Protocol);
        assert_eq!(
            error.to_string(),
            "notification of 'seq': invalid time 'yesterday'"
        );
    }

    #[tokio::test]
    async fn client_debug_hides_key() {
        let (port, _) = spawn_mock(|action, _| match action {
            "info" => Reply::Bodies(vec![info_body()]),
            _ => Reply::Refuse(Status::unimplemented("action")),
        })
        .await;
        let options = ConnectOptions::new("127.0.0.1", port).api_key("secret-key");
        let client = MosaicoClient::connect(options).await.unwrap();
        let text = format!("{client:?}");
        assert_eq!(
            text,
            format!("MosaicoClient {{ address: \"http://127.0.0.1:{port}/\", closed: false, .. }}")
        );
        client.close();
        assert!(format!("{client:?}").contains("closed: true"));
    }

    #[tokio::test]
    async fn exists_reads_status_only() {
        let (port, mock) = spawn_mock_info(
            |action, _| match action {
                "info" => Reply::Bodies(vec![info_body()]),
                _ => Reply::Refuse(Status::unimplemented("action")),
            },
            |cmd| {
                let cmd = proto::flight::GetFlightInfoCmd::decode(cmd).unwrap();
                match cmd.locator.as_str() {
                    "run" | "run/imu" => Ok(FlightInfo::new()
                        .with_endpoint(FlightEndpoint::new())
                        .with_endpoint(FlightEndpoint::new())
                        .with_app_metadata(vec![0xff, 0xff])),
                    "secret" => Err(Status::permission_denied("read permission required")),
                    _ => Err(Status::not_found("not found")),
                }
            },
        )
        .await;
        let client = MosaicoClient::connect(ConnectOptions::new("127.0.0.1", port))
            .await
            .unwrap();
        let error = client.sequence_handler("run").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Protocol);
        let error = client.topic_handler("run", "/imu").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Protocol);
        let before = mock.infos();
        assert!(client.sequence_exists("run").await.unwrap());
        assert!(client.topic_exists("run", "imu").await.unwrap());
        assert!(!client.sequence_exists("other").await.unwrap());
        assert!(!client.topic_exists("run", "/none").await.unwrap());
        assert_eq!(mock.infos() - before, 4);
        assert!(!client.sequence_exists("a/b").await.unwrap());
        assert!(!client.topic_exists("a/b", "/imu").await.unwrap());
        assert_eq!(mock.infos() - before, 4);
        let error = client.sequence_exists("secret").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    }

    #[tokio::test]
    async fn delete_errors_named() {
        let (port, _) = spawn_mock(|action, _| match action {
            "info" => Reply::Bodies(vec![info_body()]),
            _ => Reply::Refuse(Status::not_found(" not found. (NotFound)")),
        })
        .await;
        let client = MosaicoClient::connect(ConnectOptions::new("127.0.0.1", port))
            .await
            .unwrap();
        let error = client.sequence_delete("/run").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert_eq!(error.to_string(), "sequence 'run' not found");
        let error = client.session_delete("run:1").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert_eq!(error.to_string(), "session 'run:1' not found");
        let error = client.list_sequence_notifications("run").await.unwrap_err();
        assert_eq!(error.to_string(), "sequence 'run' not found");
        let error = client
            .clear_topic_notifications("run", "imu")
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "topic 'run/imu' not found");
    }
}
