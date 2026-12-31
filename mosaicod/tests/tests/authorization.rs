//! The endpoints checked with an injected [`Authorizer`], in place of the API keys.

use std::sync::Arc;

use mosaicod_core::types::{
    self,
    authorization::{
        AuthResource, Authorizer, Decision, Denial, Endpoint, FilterScope, LocatorFilter,
    },
};
use mosaicod_db as db;
use mosaicod_ext as ext;
use mosaicod_grpc as grpc;
use mosaicod_grpc_common::{BoxFuture, Result};
use mosaicod_marshal::{
    requests,
    responses::{batch_item_error::Code, sequence_info_item, topic_info_item, user_metadata_item},
};
use mosaicod_proto::v1::{flight as proto_flight, query as proto_query};
use prost::Message;
use tests::{actions, common, filter};

const SEQUENCE: &str = "test_sequence";
const TOPIC: &str = "test_sequence/topic";
const OTHER_TOPIC: &str = "test_sequence/other_topic";
const REASON: &str = "denied by the test";

/// Allows everything except the calls in `denied_calls` and the resources in `rules`, and lets
/// every resource through the locator filters except those in `filters`.
#[derive(Clone, Default)]
struct TestAuthorizer {
    denied_calls: Vec<Endpoint>,
    hidden_calls: Vec<Endpoint>,
    /// Endpoint, locator of the resource, and the decision for it.
    rules: Vec<(Endpoint, &'static str, Decision)>,
    /// Endpoint, scope, and the locator filter for them.
    filters: Vec<(Endpoint, FilterScope, LocatorFilter)>,
}

impl TestAuthorizer {
    fn deny_call(mut self, endpoint: Endpoint) -> Self {
        self.denied_calls.push(endpoint);
        self
    }

    fn hide_call(mut self, endpoint: Endpoint) -> Self {
        self.hidden_calls.push(endpoint);
        self
    }

    fn hide(mut self, endpoint: Endpoint, locator: &'static str) -> Self {
        self.rules
            .push((endpoint, locator, Decision::Deny(Denial::HideResource)));
        self
    }

    fn filter(mut self, endpoint: Endpoint, scope: FilterScope, filter: LocatorFilter) -> Self {
        self.filters.push((endpoint, scope, filter));
        self
    }

    fn deny(mut self, endpoint: Endpoint, locator: &'static str) -> Self {
        self.rules.push((
            endpoint,
            locator,
            Decision::Deny(Denial::Unauthorized(REASON.to_owned())),
        ));
        self
    }
}

impl Authorizer for TestAuthorizer {
    fn authorize_call(&self, endpoint: Endpoint) -> Decision {
        if self.denied_calls.contains(&endpoint) {
            Decision::Deny(Denial::Unauthorized(REASON.to_owned()))
        } else if self.hidden_calls.contains(&endpoint) {
            Decision::Deny(Denial::HideResource)
        } else {
            Decision::Allow
        }
    }

    fn authorize_resource(&self, endpoint: Endpoint, resource: AuthResource<'_>) -> Decision {
        let locator = resource.to_string();
        self.rules
            .iter()
            .find(|(e, l, _)| *e == endpoint && *l == locator)
            .map_or(Decision::Allow, |(_, _, decision)| decision.clone())
    }

    fn locator_filter(&self, endpoint: Endpoint, scope: FilterScope) -> LocatorFilter {
        self.filters
            .iter()
            .find(|(e, s, _)| *e == endpoint && *s == scope)
            .map_or(LocatorFilter::allow_all(), |(_, _, filter)| filter.clone())
    }
}

/// Authorizes every request with the same [`TestAuthorizer`].
struct TestAuthenticator(Arc<TestAuthorizer>);

impl grpc::Authenticator for TestAuthenticator {
    fn authenticate<'a>(
        &'a self,
        _headers: &'a tonic::codegen::http::HeaderMap,
    ) -> BoxFuture<'a, Result<Arc<dyn Authorizer>>> {
        let authorizer = self.0.clone();
        Box::pin(async move { Ok(authorizer as Arc<dyn Authorizer>) })
    }
}

async fn start(
    pool: db::testing::Pool,
    authorizer: TestAuthorizer,
) -> (common::Server, common::Client) {
    let authorizer = Arc::new(authorizer);
    let server = common::ServerBuilder::new(common::HOST, pool)
        .authenticator(Arc::new(move |_| {
            Arc::new(TestAuthenticator(authorizer.clone()))
        }))
        .build()
        .await;
    let client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;
    (server, client)
}

/// Creates [`SEQUENCE`] with a finalized session holding [`TOPIC`] and [`OTHER_TOPIC`], both
/// with data.
async fn setup(client: &mut common::Client) {
    actions::sequence_create(client, SEQUENCE, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(client, SEQUENCE).await.unwrap();
    for topic in [TOPIC, OTHER_TOPIC] {
        let topic_uuid = actions::topic_create(client, &session_uuid, topic, "")
            .await
            .unwrap();
        let batch = ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1);
        actions::do_put(client, &topic_uuid, topic, vec![batch], false)
            .await
            .unwrap();
    }
    actions::session_finalize(client, &session_uuid)
        .await
        .unwrap();
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_denied_call_rejects_the_whole_call(pool: db::testing::Pool) {
    let authorizer = TestAuthorizer::default().deny_call(Endpoint::TopicInfo);
    let (server, mut client) = start(pool, authorizer).await;
    setup(&mut client).await;

    let err = actions::topic_info(&mut client, &[TOPIC])
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    assert!(err.message().contains(REASON));

    server.shutdown().await;
}

/// A call has no resource to hide, so hiding it denies it with a generic message.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_hidden_call_is_denied(pool: db::testing::Pool) {
    let authorizer = TestAuthorizer::default().hide_call(Endpoint::TopicInfo);
    let (server, mut client) = start(pool, authorizer).await;
    setup(&mut client).await;

    let err = actions::topic_info(&mut client, &[TOPIC])
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    assert!(err.message().contains("`topic_info`"));

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_denied_resource(pool: db::testing::Pool) {
    let authorizer = TestAuthorizer::default()
        .deny(Endpoint::DoGet, TOPIC)
        .hide(Endpoint::GetSchema, TOPIC);
    let (server, mut client) = start(pool, authorizer).await;
    setup(&mut client).await;

    let err = actions::do_get(&mut client, TOPIC).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    assert!(!err.message().contains(TOPIC));

    // A hidden resource is reported as missing, even though it exists.
    let err = actions::get_schema(&mut client, TOPIC).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);

    // The other topic is not affected.
    actions::do_get(&mut client, OTHER_TOPIC).await.unwrap();

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_batch_items(pool: db::testing::Pool) {
    let authorizer = TestAuthorizer::default()
        .hide(Endpoint::TopicInfo, TOPIC)
        .deny(Endpoint::TopicInfo, OTHER_TOPIC);
    let (server, mut client) = start(pool, authorizer).await;
    setup(&mut client).await;

    let response = actions::topic_info(&mut client, &[TOPIC, OTHER_TOPIC])
        .await
        .unwrap();

    let Some(topic_info_item::Result::Error(error)) = &response.items[0].result else {
        panic!("expected an error for the hidden topic");
    };
    assert_eq!(Code::try_from(error.code).unwrap(), Code::NotFound);

    let Some(topic_info_item::Result::Error(error)) = &response.items[1].result else {
        panic!("expected an error for the denied topic");
    };
    assert_eq!(Code::try_from(error.code).unwrap(), Code::Unauthorized);
    assert!(error.message.contains(REASON));

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_sequence_lists_only_allowed_topics(pool: db::testing::Pool) {
    let authorizer = TestAuthorizer::default()
        .deny(Endpoint::GetFlightInfo, TOPIC)
        .hide(Endpoint::SequenceInfo, OTHER_TOPIC);
    let (server, mut client) = start(pool, authorizer).await;
    setup(&mut client).await;

    let flight_info = actions::get_flight_info(&mut client, SEQUENCE, None)
        .await
        .unwrap();
    let locators: Vec<String> = flight_info
        .endpoint
        .iter()
        .map(|e| actions::endpoint_app_metadata(e).locator.to_string())
        .collect();
    assert_eq!(locators, [OTHER_TOPIC]);

    let info = actions::sequence_info_single(&mut client, SEQUENCE)
        .await
        .unwrap();
    let topics: Vec<String> = info.sessions[0]
        .topics
        .iter()
        .map(ToString::to_string)
        .collect();
    assert_eq!(topics, [TOPIC]);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_session_abort_checks_the_sequence(pool: db::testing::Pool) {
    let authorizer = TestAuthorizer::default().hide(Endpoint::SessionAbortByUuid, SEQUENCE);
    let (server, mut client) = start(pool, authorizer).await;

    actions::sequence_create(&mut client, SEQUENCE, "")
        .await
        .unwrap();
    let (session_locator, session_uuid) = actions::session_create(&mut client, SEQUENCE)
        .await
        .unwrap();

    let err = actions::session_abort_by_uuid(&mut client, &session_uuid)
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
    // The session is reported as missing, never its sequence.
    assert!(err.message().contains(&session_uuid.to_string()));
    assert!(!err.message().contains(SEQUENCE));

    // The rule is on the abort by UUID only: the session is still open, and can be aborted
    // by its locator.
    actions::session_abort_by_locator(&mut client, &session_locator)
        .await
        .unwrap();

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_session_finalize_checks_the_sequence(pool: db::testing::Pool) {
    const OTHER_SEQUENCE: &str = "other_sequence";
    let authorizer = TestAuthorizer::default()
        .hide(Endpoint::SessionFinalize, SEQUENCE)
        .deny(Endpoint::SessionFinalize, OTHER_SEQUENCE);
    let (server, mut client) = start(pool, authorizer).await;

    for (sequence, code) in [
        (SEQUENCE, tonic::Code::NotFound),
        (OTHER_SEQUENCE, tonic::Code::PermissionDenied),
    ] {
        actions::sequence_create(&mut client, sequence, "")
            .await
            .unwrap();
        let (_, session_uuid) = actions::session_create(&mut client, sequence)
            .await
            .unwrap();

        let err = actions::session_finalize(&mut client, &session_uuid)
            .await
            .unwrap_err();
        assert_eq!(err.code(), code);
        if code == tonic::Code::NotFound {
            // The session is reported as missing, never its sequence.
            assert!(err.message().contains(&session_uuid.to_string()));
            assert!(!err.message().contains(sequence));
        }

        // The session is still open: a finalized one can't be aborted.
        actions::session_abort_by_uuid(&mut client, &session_uuid)
            .await
            .unwrap();
    }

    server.shutdown().await;
}

/// Panics unless `result` is an error with `code`.
fn assert_code<T>(result: std::result::Result<T, tonic::Status>, code: tonic::Code, call: &str) {
    match result {
        Ok(_) => panic!("{call} succeeded"),
        Err(err) => assert_eq!(err.code(), code, "{call}: {err}"),
    }
}

/// Every endpoint acting on a sequence or a topic checks it with its own [`Endpoint`]: hiding
/// the resource from that endpoint alone, or denying it to the endpoints that create it, makes
/// the call fail. `list_flights`, `query` and
/// `info` act on no single resource.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_every_endpoint_checks_its_resource(pool: db::testing::Pool) {
    const OPEN_SEQUENCE: &str = "open_sequence";
    const EMPTY_SEQUENCE: &str = "empty_sequence";
    const NEW_SEQUENCE: &str = "new_sequence";
    const NEW_TOPIC: &str = "open_sequence/new_topic";
    const PUT_TOPIC: &str = "open_sequence/put_topic";

    let authorizer = TestAuthorizer::default()
        .hide(Endpoint::GetFlightInfo, SEQUENCE)
        .hide(Endpoint::GetFlightInfo, TOPIC)
        .hide(Endpoint::GetSchema, TOPIC)
        .hide(Endpoint::DoGet, TOPIC)
        .hide(Endpoint::DoPut, PUT_TOPIC)
        .deny(Endpoint::SequenceCreate, NEW_SEQUENCE)
        .hide(Endpoint::SequenceDelete, SEQUENCE)
        .hide(Endpoint::SequenceInfo, SEQUENCE)
        .hide(Endpoint::SequenceMetadata, SEQUENCE)
        .hide(Endpoint::SequenceNotificationCreate, SEQUENCE)
        .hide(Endpoint::SequenceNotificationList, SEQUENCE)
        .hide(Endpoint::SequenceNotificationPurge, SEQUENCE)
        .hide(Endpoint::SessionCreate, EMPTY_SEQUENCE)
        .hide(Endpoint::SessionFinalize, OPEN_SEQUENCE)
        .hide(Endpoint::SessionAbortByUuid, OPEN_SEQUENCE)
        .hide(Endpoint::SessionAbortByLocator, OPEN_SEQUENCE)
        .deny(Endpoint::TopicCreate, NEW_TOPIC)
        .hide(Endpoint::TopicDelete, TOPIC)
        .hide(Endpoint::TopicInfo, TOPIC)
        .hide(Endpoint::TopicMetadata, TOPIC)
        .hide(Endpoint::TopicNotificationCreate, TOPIC)
        .hide(Endpoint::TopicNotificationList, TOPIC)
        .hide(Endpoint::TopicNotificationPurge, TOPIC)
        .hide(Endpoint::TopicFilterClusterize, TOPIC)
        .hide(Endpoint::TopicFilterIntersect, TOPIC);
    let (server, mut client) = start(pool, authorizer).await;
    setup(&mut client).await;

    actions::sequence_create(&mut client, OPEN_SEQUENCE, "")
        .await
        .unwrap();
    actions::sequence_create(&mut client, EMPTY_SEQUENCE, "")
        .await
        .unwrap();
    let (session_locator, session_uuid) = actions::session_create(&mut client, OPEN_SEQUENCE)
        .await
        .unwrap();
    let put_topic_uuid = actions::topic_create(&mut client, &session_uuid, PUT_TOPIC, "")
        .await
        .unwrap();

    let hidden = tonic::Code::NotFound;
    let notification_type = types::NotificationType::Error.to_string();

    assert_code(
        actions::get_flight_info(&mut client, SEQUENCE, None).await,
        hidden,
        "get_flight_info of a sequence",
    );
    assert_code(
        actions::get_flight_info(&mut client, TOPIC, None).await,
        hidden,
        "get_flight_info of a topic",
    );
    assert_code(
        actions::get_schema(&mut client, TOPIC).await,
        hidden,
        "get_schema",
    );
    assert_code(actions::do_get(&mut client, TOPIC).await, hidden, "do_get");
    let batch = ext::arrow::testing::dummy_batch(7, 10000, 5, 1, 1);
    assert_code(
        actions::do_put(&mut client, &put_topic_uuid, PUT_TOPIC, vec![batch], false).await,
        hidden,
        "do_put",
    );

    assert_code(
        actions::sequence_create(&mut client, NEW_SEQUENCE, "").await,
        tonic::Code::PermissionDenied,
        "sequence_create",
    );
    assert_code(
        actions::sequence_delete(&mut client, SEQUENCE).await,
        hidden,
        "sequence_delete",
    );
    assert_code(
        actions::sequence_notification_create(
            &mut client,
            SEQUENCE,
            notification_type.clone(),
            String::new(),
        )
        .await,
        hidden,
        "sequence_notification_create",
    );
    assert_code(
        actions::sequence_notification_list(&mut client, SEQUENCE).await,
        hidden,
        "sequence_notification_list",
    );
    assert_code(
        actions::sequence_notification_purge(&mut client, SEQUENCE).await,
        hidden,
        "sequence_notification_purge",
    );

    assert_code(
        actions::session_create(&mut client, EMPTY_SEQUENCE).await,
        hidden,
        "session_create",
    );
    assert_code(
        actions::session_finalize(&mut client, &session_uuid).await,
        hidden,
        "session_finalize",
    );
    assert_code(
        actions::session_abort_by_uuid(&mut client, &session_uuid).await,
        hidden,
        "session_abort by UUID",
    );
    assert_code(
        actions::session_abort_by_locator(&mut client, &session_locator).await,
        hidden,
        "session_abort by locator",
    );

    assert_code(
        actions::topic_create(&mut client, &session_uuid, NEW_TOPIC, "").await,
        tonic::Code::PermissionDenied,
        "topic_create",
    );
    assert_code(
        actions::topic_delete(&mut client, TOPIC).await,
        hidden,
        "topic_delete",
    );
    assert_code(
        actions::topic_notification_create(&mut client, TOPIC, notification_type, String::new())
            .await,
        hidden,
        "topic_notification_create",
    );
    assert_code(
        actions::topic_notification_list(&mut client, TOPIC).await,
        hidden,
        "topic_notification_list",
    );
    assert_code(
        actions::topic_notification_purge(&mut client, TOPIC).await,
        hidden,
        "topic_notification_purge",
    );
    assert_code(
        actions::topic_filter_clusterize(&mut client, TOPIC, 1, Default::default(), None).await,
        hidden,
        "topic_filter_clusterize",
    );
    let intersect = [TOPIC, OTHER_TOPIC]
        .map(|locator| requests::TopicClusterizeParams {
            locator: locator.to_owned(),
            ..Default::default()
        })
        .to_vec();
    assert_code(
        actions::topic_filter_intersect(&mut client, intersect, 1).await,
        hidden,
        "topic_filter_intersect",
    );

    let not_found = Code::NotFound as i32;
    let items = actions::sequence_info(&mut client, &[SEQUENCE])
        .await
        .unwrap()
        .items;
    assert!(
        matches!(&items[0].result, Some(sequence_info_item::Result::Error(e)) if e.code == not_found),
        "sequence_info"
    );
    let items = actions::sequence_metadata(&mut client, &[SEQUENCE])
        .await
        .unwrap()
        .items;
    assert!(
        matches!(&items[0].result, Some(user_metadata_item::Result::Error(e)) if e.code == not_found),
        "sequence_metadata"
    );
    let items = actions::topic_info(&mut client, &[TOPIC])
        .await
        .unwrap()
        .items;
    assert!(
        matches!(&items[0].result, Some(topic_info_item::Result::Error(e)) if e.code == not_found),
        "topic_info"
    );
    let items = actions::topic_metadata(&mut client, &[TOPIC])
        .await
        .unwrap()
        .items;
    assert!(
        matches!(&items[0].result, Some(user_metadata_item::Result::Error(e)) if e.code == not_found),
        "topic_metadata"
    );

    server.shutdown().await;
}

fn patterns(allow: &[&str], deny: &[&str]) -> LocatorFilter {
    LocatorFilter::patterns(
        allow.iter().map(|p| p.parse().unwrap()).collect(),
        deny.iter().map(|p| p.parse().unwrap()).collect(),
    )
}

/// Lists the sequences in name order, `limit` at a time (0 for all), after `cursor` if given.
async fn list_sequence_names(
    client: &mut common::Client,
    limit: u32,
    cursor: Option<proto_flight::SequenceCursor>,
) -> (Vec<String>, Option<proto_flight::SequenceCursor>) {
    let start = match cursor {
        Some(cursor) => proto_flight::list_flights_cmd::Start::Cursor(cursor),
        None => {
            proto_flight::list_flights_cmd::Start::OrderBy(proto_flight::SequenceOrder::Name as i32)
        }
    };
    let cmd = proto_flight::ListFlightsCmd {
        limit,
        start: Some(start),
    };
    let infos = actions::list_flights(client, cmd.encode_to_vec())
        .await
        .unwrap();
    let names = infos
        .iter()
        .map(|info| info.flight_descriptor.as_ref().unwrap().path[0].clone())
        .collect();
    let last_cursor = infos.last().map(|info| {
        proto_flight::SequenceListItemAppMetadata::decode(info.app_metadata.as_ref())
            .unwrap()
            .cursor
            .unwrap()
    });
    (names, last_cursor)
}

/// `list_flights` lists only the sequences passing the filter, and its pages are full.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_list_flights_lists_only_filtered_sequences(pool: db::testing::Pool) {
    let authorizer = TestAuthorizer::default().filter(
        Endpoint::ListFlights,
        FilterScope::Sequence,
        patterns(&["seq_*"], &["seq_b"]),
    );
    let (server, mut client) = start(pool, authorizer).await;
    for name in ["seq_a", "seq_b", "seq_c", "other"] {
        actions::sequence_create(&mut client, name, "")
            .await
            .unwrap();
    }

    let (all, _) = list_sequence_names(&mut client, 0, None).await;
    assert_eq!(all, vec!["seq_a", "seq_c"]);

    let (first, cursor) = list_sequence_names(&mut client, 1, None).await;
    assert_eq!(first, vec!["seq_a"]);
    let (second, _) = list_sequence_names(&mut client, 1, cursor).await;
    assert_eq!(second, vec!["seq_c"]);

    server.shutdown().await;
}

/// Runs `query` and returns the sorted locators of the topics found.
async fn query_topics(client: &mut common::Client, query: proto_query::Filter) -> Vec<String> {
    let mut topics: Vec<String> = actions::query(client, query)
        .await
        .unwrap()
        .into_iter()
        .flat_map(|item| item.topics.into_iter().map(|topic| topic.locator))
        .collect();
    topics.sort();
    topics
}

fn by_sequence_name() -> proto_query::Filter {
    proto_query::Filter {
        sequence: Some(proto_query::SequenceFilter {
            name: Some(filter::eq(SEQUENCE)),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn by_data() -> proto_query::Filter {
    proto_query::Filter {
        ontology: Some(filter::ontology_filter([("mock.value", filter::ex())])),
        ..Default::default()
    }
}

/// `query` returns only the topics passing the filter of the topics, whatever its conditions,
/// even without any.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_query_returns_only_filtered_topics(pool: db::testing::Pool) {
    let authorizer = TestAuthorizer::default().filter(
        Endpoint::Query,
        FilterScope::Topic,
        patterns(&["*"], &[OTHER_TOPIC]),
    );
    let (server, mut client) = start(pool, authorizer).await;
    setup(&mut client).await;

    assert_eq!(
        query_topics(&mut client, by_sequence_name()).await,
        vec![TOPIC]
    );
    assert_eq!(query_topics(&mut client, by_data()).await, vec![TOPIC]);
    assert_eq!(
        query_topics(&mut client, proto_query::Filter::default()).await,
        vec![TOPIC]
    );

    server.shutdown().await;
}

/// `query` applies the filter of a scope only when one of its conditions uses it.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_query_applies_the_scopes_of_its_conditions(pool: db::testing::Pool) {
    let authorizer = TestAuthorizer::default()
        .filter(
            Endpoint::Query,
            FilterScope::Sequence,
            LocatorFilter::deny_all(),
        )
        .filter(
            Endpoint::Query,
            FilterScope::TopicData,
            patterns(&[OTHER_TOPIC], &[]),
        );
    let (server, mut client) = start(pool, authorizer).await;
    setup(&mut client).await;

    // The condition on the sequence name asks for the filter of the sequences.
    assert!(
        query_topics(&mut client, by_sequence_name())
            .await
            .is_empty()
    );
    // The condition on the data asks for the filter of the topic data, not of the sequences.
    assert_eq!(
        query_topics(&mut client, by_data()).await,
        vec![OTHER_TOPIC]
    );

    server.shutdown().await;
}
