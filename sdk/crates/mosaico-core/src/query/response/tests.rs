use std::sync::atomic::Ordering;
use std::time::Duration;

use tonic::Status;

use super::*;
use crate::mock::{Mock, Reply, info_body, spawn_mock, stored, topic_infos};
use crate::query::{Operator, QueryOntologyCatalog, QuerySequence, QueryableField};

async fn serve_writing(
    respond: impl Fn(&str, &[u8]) -> Reply + Send + Sync + 'static,
    writing: &'static [&'static str],
) -> (Connection, Arc<Mock>) {
    let (port, mock) = spawn_mock(move |action, body| match action {
        "topic_info" => topic_infos(body, |locator| {
            Some(stored((!writing.contains(&locator)).then_some(5), 7))
        }),
        _ => respond(action, body),
    })
    .await;
    (Connection::offline_at(1 << 20, port), mock)
}

async fn serve(
    respond: impl Fn(&str, &[u8]) -> Reply + Send + Sync + 'static,
) -> (Connection, Arc<Mock>) {
    serve_writing(respond, &[]).await
}

#[tokio::test]
async fn gzip_refused_at_connect() {
    let (port, _) = spawn_mock(|action, _| match action {
        "info" => Reply::Bodies(vec![info_body()]),
        _ => Reply::Refuse(Status::unimplemented(action.to_owned())),
    })
    .await;
    let plain = crate::ConnectOptions::new("127.0.0.1", port);
    crate::MosaicoClient::connect(plain.clone()).await.unwrap();
    let gzip = plain.compression(crate::Compression::Gzip);
    let started = std::time::Instant::now();
    let error = crate::MosaicoClient::connect(gzip).await.err().unwrap();
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(error.to_string().contains("gzip"), "{error}");
}

fn query_body(items: &[(&str, &[(&str, &str)])]) -> Vec<u8> {
    proto::responses::Query {
        items: items
            .iter()
            .map(|(sequence, topics)| proto::responses::QueryItem {
                sequence: sequence.to_string(),
                topics: topics
                    .iter()
                    .map(|(locator, tag)| proto::responses::QueryItemTopic {
                        locator: locator.to_string(),
                        ontology_tag: tag.to_string(),
                    })
                    .collect(),
            })
            .collect(),
    }
    .encode_to_vec()
}

fn cluster_body(id: u64, start: Option<i64>, end: Option<i64>) -> Vec<u8> {
    proto::responses::TopicFilterClusterize {
        ts: Some(proto::time::TimestampRange {
            start_ns: start,
            end_ns: end,
        }),
        id,
    }
    .encode_to_vec()
}

fn standard() -> Vec<u8> {
    query_body(&[
        (
            "run_b",
            &[("run_b/imu", "IMU"), ("run_b/cam/left", "Image")][..],
        ),
        ("run_a", &[("run_a/imu", "IMU")][..]),
    ])
}

fn data_query() -> Query {
    Query::new().append(
        QueryOntologyCatalog::new()
            .with_expression(QueryableField::new("IMU.acceleration.x").gt(1.0))
            .with_expression(QueryableField::new("IMU.acceleration.y").max().lt(5.0))
            .with_expression(QueryableField::new("Image.width").neq(640)),
    )
}

async fn standard_response(
    reply: impl Fn(&str, &[u8]) -> Reply + Send + Sync + 'static,
) -> (Connection, Arc<Mock>, QueryResponse) {
    let (connection, mock) = serve(move |action, body| match action {
        "query" => Reply::Bodies(vec![standard()]),
        _ => reply(action, body),
    })
    .await;
    let response = QueryResponse::run(&connection, &data_query())
        .await
        .unwrap();
    (connection, mock, response)
}

fn params(body: &[u8]) -> proto::requests::TopicClusterizeParams {
    proto::requests::TopicClusterizeParams::decode(body).unwrap()
}

fn fields(params: &proto::requests::TopicClusterizeParams) -> Vec<String> {
    params
        .ontology
        .as_ref()
        .unwrap()
        .predicates
        .iter()
        .map(|predicate| predicate.field.clone())
        .collect()
}

fn topic<'a>(
    response: &'a QueryResponse,
    sequence: &str,
    name: &str,
) -> &'a QueryResponseItemTopic {
    response
        .iter()
        .find(|item| item.sequence_name() == sequence)
        .unwrap()
        .topics()
        .iter()
        .find(|topic| topic.name() == name)
        .unwrap()
}

#[tokio::test]
async fn query_payload() {
    let (connection, mock) = serve(|_, _| Reply::Bodies(vec![standard()])).await;
    let query = data_query();
    let response = QueryResponse::run(&connection, &query).await.unwrap();
    let calls = mock.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "query");
    assert_eq!(Some(calls[0].1.clone()), query.encode().unwrap());
    let sequences: Vec<&str> = response
        .iter()
        .map(QueryResponseItem::sequence_name)
        .collect();
    assert_eq!(sequences, ["run_a", "run_b"]);
    let names: Vec<&str> = response.items()[1]
        .topics()
        .iter()
        .map(QueryResponseItemTopic::name)
        .collect();
    assert_eq!(names, ["/cam/left", "/imu"]);
    let camera = &response.items()[1].topics()[0];
    assert_eq!(
        (
            camera.locator(),
            camera.sequence_name(),
            camera.ontology_tag()
        ),
        ("run_b/cam/left", "run_b", "Image")
    );
    assert_eq!(response.len(), 2);
    assert_eq!(connection.lane_streams(), [0]);
}

#[tokio::test]
async fn items_by_value() {
    let (connection, _mock) = serve(|_, _| Reply::Bodies(vec![standard()])).await;
    let response = QueryResponse::run(&connection, &data_query())
        .await
        .unwrap();
    let items: Vec<QueryResponseItem> = response.into_iter().collect();
    let topics: Vec<QueryResponseItemTopic> = items
        .into_iter()
        .flat_map(QueryResponseItem::into_topics)
        .collect();
    let locators: Vec<&str> = topics.iter().map(QueryResponseItemTopic::locator).collect();
    assert_eq!(locators, ["run_a/imu", "run_b/cam/left", "run_b/imu"]);
}

#[tokio::test]
async fn empty_query() {
    let (connection, mock) = serve(|_, _| Reply::Bodies(vec![standard()])).await;
    let response = QueryResponse::run(&connection, &Query::new())
        .await
        .unwrap();
    assert!(response.is_empty());
    let parts = Query::new()
        .append(QuerySequence::new())
        .append(QueryOntologyCatalog::new());
    assert!(
        QueryResponse::run(&connection, &parts)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        mock.calls(),
        [] as [(std::string::String, std::vec::Vec<u8>); 0]
    );
    connection.close();
    let closed = QueryResponse::run(&connection, &Query::new())
        .await
        .unwrap_err();
    assert_eq!(closed.kind(), ErrorKind::Closed);
}

#[tokio::test]
async fn empty_answers() {
    let (connection, _mock) = serve(|_, _| Reply::Bodies(vec![Vec::new()])).await;
    assert!(
        QueryResponse::run(&connection, &data_query())
            .await
            .unwrap()
            .is_empty()
    );
    let (connection, _mock) = serve(|_, _| Reply::Bodies(Vec::new())).await;
    assert!(
        QueryResponse::run(&connection, &data_query())
            .await
            .unwrap()
            .is_empty()
    );
    let (connection, _mock) = serve(|_, _| {
        Reply::Bodies(vec![
            query_body(&[("b", &[("b/x", "IMU")][..])]),
            query_body(&[("a", &[("a/x", "IMU")][..])]),
        ])
    })
    .await;
    let response = QueryResponse::run(&connection, &data_query())
        .await
        .unwrap();
    let sequences: Vec<&str> = response
        .iter()
        .map(QueryResponseItem::sequence_name)
        .collect();
    assert_eq!(sequences, ["a", "b"]);
}

#[tokio::test]
async fn bad_locator() {
    for locator in ["other/imu", "run/", "run", "runner/imu"] {
        let body = query_body(&[("run", &[(locator, "IMU")][..])]);
        let (connection, _mock) = serve(move |_, _| Reply::Bodies(vec![body.clone()])).await;
        let error = QueryResponse::run(&connection, &data_query())
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Protocol, "{locator}");
        assert!(
            error.to_string().contains("outside its sequence"),
            "{error}"
        );
    }
    let body = query_body(&[("run", &[("/run/imu", "IMU")][..])]);
    let (connection, _mock) = serve(move |_, _| Reply::Bodies(vec![body.clone()])).await;
    let response = QueryResponse::run(&connection, &data_query())
        .await
        .unwrap();
    assert_eq!(response.items()[0].topics()[0].name(), "/imu");
    assert_eq!(response.items()[0].topics()[0].locator(), "run/imu");
    let (connection, _mock) = serve(|_, _| Reply::Bodies(vec![vec![0xff, 0xff]])).await;
    let error = QueryResponse::run(&connection, &data_query())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Protocol);
}

#[tokio::test]
async fn server_errors() {
    let (connection, _mock) =
        serve(|_, _| Reply::Refuse(Status::invalid_argument("bad field `IMU.x`"))).await;
    let error = QueryResponse::run(&connection, &data_query())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    assert!(error.to_string().contains("bad field"), "{error}");
    let invalid = Query::new()
        .append(QueryOntologyCatalog::new().with_expression(QueryableField::new("IMU").gt(1)));
    let (connection, mock) = serve(|_, _| Reply::Bodies(vec![standard()])).await;
    let error = QueryResponse::run(&connection, &invalid).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    assert_eq!(
        mock.calls(),
        [] as [(std::string::String, std::vec::Vec<u8>); 0]
    );
}

#[test]
fn cluster_decode() {
    let action = ActionKind::TopicFilterClusterize;
    let cluster = TopicCluster::decode(&cluster_body(3, Some(10), Some(20)), action).unwrap();
    assert_eq!(cluster.id, 3);
    assert_eq!(
        cluster.range(),
        TimestampRange::new(Some(10.into()), Some(21.into()))
    );
    let open = TopicCluster::decode(&cluster_body(0, None, None), action).unwrap();
    assert_eq!(open.first_timestamp_ns, Timestamp::MIN);
    assert_eq!(open.last_timestamp_ns, Timestamp::MAX);
    assert_eq!(
        open.range(),
        TimestampRange::new(Some(Timestamp::MIN), None)
    );
    let single = TopicCluster::decode(&cluster_body(1, Some(5), Some(5)), action).unwrap();
    assert!(single.range().check().is_ok());
    let inverted = TopicCluster::decode(&cluster_body(1, Some(6), Some(5)), action).unwrap_err();
    assert_eq!(inverted.kind(), ErrorKind::Protocol);
    let empty = TopicCluster::decode(&[], action).unwrap_err();
    assert!(
        empty.to_string().contains("without a time range"),
        "{empty}"
    );
}

#[tokio::test]
async fn cluster_payload() {
    let (connection, mock, response) = standard_response(|_, _| {
        Reply::Bodies(vec![
            cluster_body(0, Some(1), Some(9)),
            cluster_body(1, Some(20), Some(30)),
        ])
    })
    .await;
    let imu = topic(&response, "run_a", "/imu");
    let clusters = imu.clusterize(7, 5..100).await.unwrap();
    assert_eq!(clusters.len(), 2);
    assert_eq!(
        clusters[1].range(),
        TimestampRange::new(Some(20.into()), Some(31.into()))
    );
    let (action, body) = mock.calls().pop().unwrap();
    assert_eq!(action, "topic_filter_clusterize");
    let sent = params(&body);
    assert_eq!(sent.locator, "run_a/imu");
    assert_eq!(sent.clustering_dt_ns, 7);
    assert_eq!(fields(&sent), ["IMU.acceleration.x"]);
    let range = sent.timestamp_range.unwrap();
    assert_eq!((range.start_ns, range.end_ns), (Some(5), Some(100)));
    imu.clusterize(0, ..).await.unwrap();
    let (_, body) = mock.calls().pop().unwrap();
    assert!(params(&body).timestamp_range.is_none());
    assert_eq!(mock.lookups().len(), 1);
    let camera = topic(&response, "run_b", "/cam/left");
    camera.clusterize(0, ..).await.unwrap();
    let (_, body) = mock.calls().pop().unwrap();
    let sent = params(&body);
    assert_eq!(fields(&sent), ["Image.width"]);
    let condition = sent.ontology.unwrap().predicates[0]
        .condition
        .clone()
        .unwrap();
    assert_eq!(Operator::from_proto(condition.op), Some(Operator::Neq));
    assert_eq!(connection.lane_streams(), [0]);
}

#[tokio::test]
async fn cluster_checks() {
    let (connection, mock) = serve(|action, _| match action {
        "query" => Reply::Bodies(vec![standard()]),
        _ => Reply::Bodies(Vec::new()),
    })
    .await;
    let catalog = Query::new().append(QuerySequence::new().with_name("run_a"));
    let response = QueryResponse::run(&connection, &catalog).await.unwrap();
    let imu = topic(&response, "run_a", "/imu");
    let error = imu.clusterize(0, ..).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    assert!(
        error
            .to_string()
            .starts_with("topic 'run_a/imu': At least 1 filtering condition"),
        "{error}"
    );
    let aggregated = Query::new().append(
        QueryOntologyCatalog::new()
            .with_expression(QueryableField::new("IMU.acceleration.y").max().lt(5.0)),
    );
    let response = QueryResponse::run(&connection, &aggregated).await.unwrap();
    let error = topic(&response, "run_a", "/imu")
        .clusterize(0, ..)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("unexpected aggregator"),
        "{error}"
    );
    let response = QueryResponse::run(&connection, &data_query())
        .await
        .unwrap();
    let range = TimestampRange::new(Some(5.into()), Some(5.into()));
    let error = topic(&response, "run_a", "/imu")
        .clusterize(0, range)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    assert_eq!(mock.actions(), ["query", "query", "query"]);
}

#[tokio::test]
async fn cluster_errors() {
    let (_connection, _mock, response) = standard_response(|_, _| {
        Reply::Fail(
            vec![cluster_body(0, Some(1), Some(2))],
            Status::internal("query engine failed"),
        )
    })
    .await;
    let error = topic(&response, "run_a", "/imu")
        .clusterize(0, ..)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Server);
    assert!(
        error
            .to_string()
            .starts_with("topic 'run_a/imu': query engine failed"),
        "{error}"
    );
    let (_connection, _mock, response) =
        standard_response(|_, _| Reply::Refuse(Status::not_found("topic missing"))).await;
    let error = topic(&response, "run_a", "/imu")
        .clusterize(0, ..)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound);
    let (_connection, _mock, response) =
        standard_response(|_, _| Reply::Bodies(vec![vec![0xff]])).await;
    let error = topic(&response, "run_a", "/imu")
        .clusterize(0, ..)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Protocol);
}

#[tokio::test]
async fn clusterize_all_width() {
    let body = query_body(&[(
        "run",
        &(0..10)
            .map(|i| (format!("run/imu_{i}"), "IMU"))
            .collect::<Vec<_>>()
            .iter()
            .map(|(locator, tag)| (locator.as_str(), *tag))
            .collect::<Vec<_>>()[..],
    )]);
    let (connection, mock) = serve(move |action, _| match action {
        "query" => Reply::Bodies(vec![body.clone()]),
        _ => Reply::Slow(
            Duration::from_millis(150),
            vec![cluster_body(0, Some(1), Some(2))],
        ),
    })
    .await;
    let response = QueryResponse::run(&connection, &data_query())
        .await
        .unwrap();
    let options = ClusterOptions::new()
        .clustering_dt_ns(9)
        .clustering_dt_ns_for("Image", 4);
    let all = response.items()[0].clusterize_all(&options).await.unwrap();
    assert_eq!(all.len(), 10);
    assert!(all.contains_key("/imu_7"));
    assert_eq!(mock.peak.load(Ordering::SeqCst), CLUSTER_CALLS);
    let sent: Vec<u64> = mock
        .calls()
        .iter()
        .filter(|(action, _)| action == "topic_filter_clusterize")
        .map(|(_, body)| params(body).clustering_dt_ns)
        .collect();
    assert_eq!(sent, [9; 10]);
    assert_eq!(connection.lane_streams(), [0]);
}

#[tokio::test]
async fn clusterize_all_errors() {
    let (connection, mock, response) = standard_response(|_, body| {
        if params(body).locator == "run_b/imu" {
            Reply::Refuse(Status::internal("database failure"))
        } else {
            Reply::Bodies(vec![cluster_body(0, Some(1), Some(2))])
        }
    })
    .await;
    let item = &response.items()[1];
    let error = item
        .clusterize_all(&ClusterOptions::new())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("topic 'run_b/imu': database failure"),
        "{error}"
    );
    let catalog = Query::new().append(
        QueryOntologyCatalog::new()
            .with_expression(QueryableField::new("IMU.acceleration.x").gt(1.0)),
    );
    let response = QueryResponse::run(&connection, &catalog).await.unwrap();
    let before = mock.calls().len();
    let error = response.items()[1]
        .clusterize_all(&ClusterOptions::new())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("topic 'run_b/cam/left': At least 1"),
        "{error}"
    );
    assert_eq!(mock.calls().len(), before);
}

#[tokio::test]
async fn cluster_unfinalized() {
    let (connection, mock) = serve_writing(
        |action, _| match action {
            "query" => Reply::Bodies(vec![standard()]),
            _ => Reply::Bodies(vec![cluster_body(0, Some(1), Some(2))]),
        },
        &["run_b/imu"],
    )
    .await;
    let response = QueryResponse::run(&connection, &data_query())
        .await
        .unwrap();
    let item = &response.items()[1];
    let errors = [
        topic(&response, "run_b", "/imu")
            .clusterize(0, ..)
            .await
            .unwrap_err(),
        item.clusterize_all(&ClusterOptions::new())
            .await
            .unwrap_err(),
        item.intersect(&[], &IntersectOptions::new())
            .await
            .unwrap_err(),
    ];
    for error in errors {
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert_eq!(
            error.to_string(),
            "topic 'run_b/imu' is still being written: it can be clusterized once finalized"
        );
    }
    assert_eq!(mock.actions(), ["query"]);
    topic(&response, "run_b", "/cam/left")
        .clusterize(0, ..)
        .await
        .unwrap();
    assert_eq!(mock.actions(), ["query", "topic_filter_clusterize"]);
}

#[tokio::test]
async fn intersect_payload() {
    let (connection, mock, response) =
        standard_response(|_, _| Reply::Bodies(vec![cluster_body(0, Some(3), Some(4))])).await;
    let item = &response.items()[1];
    let options = IntersectOptions::new()
        .intersect_dt_ns(11)
        .clustering_dt_ns(2)
        .clustering_dt_ns_for("Image", 6);
    let windows = item.intersect(&[], &options).await.unwrap();
    assert_eq!(windows.len(), 1);
    let (action, body) = mock.calls().pop().unwrap();
    assert_eq!(action, "topic_filter_intersect");
    let sent = proto::requests::TopicFilterIntersect::decode(body.as_slice()).unwrap();
    assert_eq!(sent.intersect_dt_ns, 11);
    let topics: Vec<(&str, u64)> = sent
        .topics
        .iter()
        .map(|topic| (topic.locator.as_str(), topic.clustering_dt_ns))
        .collect();
    assert_eq!(topics, [("run_b/cam/left", 6), ("run_b/imu", 2)]);
    assert!(
        sent.topics
            .iter()
            .all(|topic| topic.timestamp_range.is_none())
    );
    let camera = &item.topics()[0];
    let imu = &item.topics()[1];
    camera
        .intersect(&[imu, camera, imu], &options)
        .await
        .unwrap();
    let (_, body) = mock.calls().pop().unwrap();
    let sent = proto::requests::TopicFilterIntersect::decode(body.as_slice()).unwrap();
    assert_eq!(sent.topics.len(), 2);
    assert_eq!(connection.lane_streams(), [0]);
}

#[tokio::test]
async fn intersect_single() {
    let (_connection, mock, response) =
        standard_response(|_, _| Reply::Bodies(vec![cluster_body(0, Some(3), Some(4))])).await;
    let imu = topic(&response, "run_a", "/imu");
    let options = IntersectOptions::new()
        .intersect_dt_ns(5)
        .clustering_dt_ns(3);
    let windows = imu.intersect(&[imu], &options).await.unwrap();
    assert_eq!(windows.len(), 1);
    let (action, body) = mock.calls().pop().unwrap();
    assert_eq!(action, "topic_filter_clusterize");
    assert_eq!(params(&body).clustering_dt_ns, 3);
    response.items()[0].intersect(&[], &options).await.unwrap();
    assert_eq!(mock.calls().pop().unwrap().0, "topic_filter_clusterize");
}

#[tokio::test]
async fn intersect_checks() {
    let (_connection, mock, response) = standard_response(|_, _| Reply::Bodies(Vec::new())).await;
    let options = IntersectOptions::new();
    let a = topic(&response, "run_a", "/imu");
    let b = topic(&response, "run_b", "/imu");
    let error = a.intersect(&[b], &options).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    assert!(
        error
            .to_string()
            .contains("all topics must belong to sequence run_a"),
        "{error}"
    );
    let error = response.items()[0]
        .intersect(&[&response.items()[1]], &options)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidArgument);
    let (_other_connection, _other_mock, other) =
        standard_response(|_, _| Reply::Bodies(Vec::new())).await;
    let foreign = topic(&other, "run_a", "/imu");
    let error = a.intersect(&[foreign], &options).await.unwrap_err();
    assert!(error.to_string().contains("one client"), "{error}");
    assert_eq!(mock.actions(), ["query"]);
}

#[tokio::test]
async fn intersect_mixed_queries() {
    let (connection, mock) = serve(|action, _| match action {
        "query" => Reply::Bodies(vec![standard()]),
        _ => Reply::Bodies(Vec::new()),
    })
    .await;
    let first = QueryResponse::run(&connection, &data_query())
        .await
        .unwrap();
    let second_query = Query::new().append(
        QueryOntologyCatalog::new()
            .with_expression(QueryableField::new("IMU.acceleration.z").lt(0.0)),
    );
    let second = QueryResponse::run(&connection, &second_query)
        .await
        .unwrap();
    let a = topic(&first, "run_a", "/imu");
    let b = topic(&second, "run_a", "/imu");
    a.intersect(&[b], &IntersectOptions::new()).await.unwrap();
    let (action, body) = mock.calls().pop().unwrap();
    assert_eq!(action, "topic_filter_intersect");
    let sent = proto::requests::TopicFilterIntersect::decode(body.as_slice()).unwrap();
    let all: Vec<Vec<String>> = sent.topics.iter().map(fields).collect();
    assert_eq!(
        all,
        [
            vec!["IMU.acceleration.x".to_owned()],
            vec!["IMU.acceleration.z".to_owned()]
        ]
    );
}

#[tokio::test]
async fn close_cancels() {
    let (connection, _mock, response) = standard_response(|_, _| Reply::Hang).await;
    let imu = topic(&response, "run_a", "/imu").clone();
    let call = tokio::spawn(async move { imu.clusterize(0, ..).await });
    for _ in 0..100 {
        if connection.lane_streams() == [1] {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(connection.lane_streams(), [1]);
    connection.close();
    let error = call.await.unwrap().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Closed);
    assert_eq!(connection.lane_streams(), [0]);
    let error = topic(&response, "run_a", "/imu")
        .clusterize(0, ..)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Closed);
}

#[tokio::test]
async fn query_drop_releases() {
    let (connection, _mock) = serve(|_, _| Reply::Hang).await;
    let query = data_query();
    let waited = tokio::time::timeout(
        Duration::from_millis(100),
        QueryResponse::run(&connection, &query),
    )
    .await;
    assert!(waited.is_err());
    assert_eq!(connection.lane_streams(), [0]);
}

#[tokio::test]
async fn to_query_parts() {
    let (_connection, _mock, response) = standard_response(|_, _| Reply::Bodies(Vec::new())).await;
    let sequence = response.to_query_sequence().unwrap();
    let topic = response.to_query_topic().unwrap();
    let encoded = Query::new()
        .append(sequence)
        .append(topic)
        .encode()
        .unwrap()
        .unwrap();
    let request = proto::requests::Query::decode(encoded.as_slice()).unwrap();
    let filter = request.filter.unwrap();
    let names =
        |condition: Option<proto::query::Condition>| match condition.unwrap().value.unwrap().kind {
            Some(proto::query::value::Kind::TextArray(texts)) => texts.values,
            other => panic!("{other:?}"),
        };
    assert_eq!(names(filter.sequence.unwrap().name), ["run_a", "run_b"]);
    assert_eq!(names(filter.topic.unwrap().name), ["/cam/left", "/imu"]);
    let empty = QueryResponse::default();
    assert_eq!(
        empty.to_query_sequence().unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        empty.to_query_topic().unwrap_err().kind(),
        ErrorKind::InvalidArgument
    );
}

#[tokio::test]
async fn calls_spill_lanes() {
    let (connection, _mock) = serve(|action, _| match action {
        "query" => Reply::Bodies(vec![standard()]),
        _ => Reply::Hang,
    })
    .await;
    let connection = connection.with_max_streams(2);
    let response = QueryResponse::run(&connection, &data_query())
        .await
        .unwrap();
    let imu = topic(&response, "run_a", "/imu").clone();
    let calls: Vec<_> = (0..5)
        .map(|_| {
            let imu = imu.clone();
            tokio::spawn(async move { imu.clusterize(0, ..).await })
        })
        .collect();
    for _ in 0..200 {
        if connection.lane_streams().iter().sum::<usize>() == 5 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(connection.lane_streams(), [2, 2, 1]);
    connection.close();
    for call in calls {
        assert_eq!(call.await.unwrap().unwrap_err().kind(), ErrorKind::Closed);
    }
    assert_eq!(connection.lane_streams().iter().sum::<usize>(), 0);
}

#[tokio::test]
async fn first_error_cancels() {
    let (connection, _mock, response) = standard_response(|_, body| {
        if params(body).locator == "run_b/cam/left" {
            Reply::Refuse(Status::internal("database failure"))
        } else {
            Reply::Hang
        }
    })
    .await;
    let waited = tokio::time::timeout(
        Duration::from_secs(5),
        response.items()[1].clusterize_all(&ClusterOptions::new()),
    )
    .await
    .unwrap();
    assert!(waited.unwrap_err().to_string().contains("database failure"));
    assert_eq!(connection.lane_streams(), [0]);
}

#[tokio::test]
async fn futures_send() {
    fn send<T: Send>(_: &T) {}
    let (connection, _mock, response) = standard_response(|_, _| Reply::Hang).await;
    let item = &response.items()[0];
    let topic = &item.topics()[0];
    send(&QueryResponse::run(&connection, &data_query()));
    send(&item.clusterize_all(&ClusterOptions::new()));
    send(&item.intersect(&[], &IntersectOptions::new()));
    send(&topic.clusterize(0, ..));
    send(&topic.intersect(&[], &IntersectOptions::new()));
    send(&clusterize_topics(&[topic], &ClusterOptions::new()));
    send(&intersect_topics(&[topic], &IntersectOptions::new()));
}

#[tokio::test]
async fn closed_first() {
    let (connection, mock, response) = standard_response(|_, _| Reply::Bodies(Vec::new())).await;
    connection.close();
    let a = topic(&response, "run_a", "/imu");
    let b = topic(&response, "run_b", "/imu");
    let empty = TimestampRange::new(Some(5.into()), Some(5.into()));
    let options = IntersectOptions::new();
    assert_eq!(
        a.clusterize(0, empty).await.unwrap_err().kind(),
        ErrorKind::Closed
    );
    assert_eq!(
        a.intersect(&[b], &options).await.unwrap_err().kind(),
        ErrorKind::Closed
    );
    assert_eq!(
        response.items()[0]
            .clusterize_all(&ClusterOptions::new())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Closed
    );
    assert_eq!(mock.actions(), ["query"]);
}

#[tokio::test]
async fn nan_dedup() {
    let (connection, mock) = serve(|action, _| match action {
        "query" => Reply::Bodies(vec![standard()]),
        _ => Reply::Bodies(vec![cluster_body(0, Some(3), Some(4))]),
    })
    .await;
    let query = Query::new().append(
        QueryOntologyCatalog::new()
            .with_expression(QueryableField::new("IMU.acceleration.x").neq(f64::NAN)),
    );
    let response = QueryResponse::run(&connection, &query).await.unwrap();
    let imu = topic(&response, "run_a", "/imu");
    let options = IntersectOptions::new().intersect_dt_ns(5);
    imu.intersect(&[imu], &options).await.unwrap();
    assert_eq!(mock.actions(), ["query", "topic_filter_clusterize"]);
}

#[tokio::test]
async fn intersect_order() {
    let (_connection, mock, response) = standard_response(|_, _| Reply::Bodies(Vec::new())).await;
    let camera = topic(&response, "run_b", "/cam/left");
    let imu = topic(&response, "run_b", "/imu");
    let options = IntersectOptions::new().intersect_dt_ns(5);
    imu.intersect(&[camera], &options).await.unwrap();
    camera.intersect(&[imu], &options).await.unwrap();
    let calls = mock.calls();
    let [_, (_, first), (_, second)] = calls.as_slice() else {
        panic!("{:?}", mock.actions());
    };
    assert_eq!(first, second);
    let sent = proto::requests::TopicFilterIntersect::decode(first.as_slice()).unwrap();
    assert_eq!(sent.topics[0].locator, "run_b/cam/left");
}

#[tokio::test]
async fn clusterize_list_order() {
    for slow in ["run_a/imu", "run_b/imu"] {
        let (_connection, _mock, response) = standard_response(move |_, body| {
            let locator = params(body).locator;
            let id = if locator == "run_a/imu" { 1 } else { 2 };
            let clusters = vec![cluster_body(id, Some(1), Some(2))];
            if locator == slow {
                Reply::Slow(Duration::from_millis(150), clusters)
            } else {
                Reply::Bodies(clusters)
            }
        })
        .await;
        let a = topic(&response, "run_a", "/imu");
        let b = topic(&response, "run_b", "/imu");
        let options = ClusterOptions::new();
        let ab = clusterize_topics(&[a, b], &options).await.unwrap();
        assert_eq!(ab["/imu"][0].id, 2);
        let ba = clusterize_topics(&[b, a], &options).await.unwrap();
        assert_eq!(ba["/imu"][0].id, 1);
    }
}

#[tokio::test]
async fn response_equality() {
    let reply = |action: &str, _: &[u8]| match action {
        "query" => Reply::Bodies(vec![standard()]),
        _ => Reply::Bodies(Vec::new()),
    };
    let (connection, _mock) = serve(reply).await;
    let first = QueryResponse::run(&connection, &data_query())
        .await
        .unwrap();
    let again = QueryResponse::run(&connection, &data_query())
        .await
        .unwrap();
    assert_eq!(first, again);
    assert_eq!(
        topic(&first, "run_a", "/imu"),
        topic(&again, "run_a", "/imu")
    );
    assert_ne!(
        topic(&first, "run_a", "/imu"),
        topic(&first, "run_b", "/imu")
    );
    let other_query = Query::new().append(
        QueryOntologyCatalog::new()
            .with_expression(QueryableField::new("IMU.acceleration.z").lt(0.0)),
    );
    let other = QueryResponse::run(&connection, &other_query).await.unwrap();
    assert_ne!(
        topic(&first, "run_a", "/imu"),
        topic(&other, "run_a", "/imu")
    );
    assert_ne!(first, other);
    let images = Query::new().append(
        QueryOntologyCatalog::new()
            .with_expression(QueryableField::new("IMU.acceleration.z").lt(0.0))
            .with_expression(QueryableField::new("Image.width").neq(640)),
    );
    let images = QueryResponse::run(&connection, &images).await.unwrap();
    assert_eq!(
        topic(&first, "run_b", "/cam/left"),
        topic(&images, "run_b", "/cam/left")
    );
    assert_ne!(
        topic(&first, "run_b", "/imu"),
        topic(&images, "run_b", "/imu")
    );
    let (elsewhere, _mock) = serve(reply).await;
    let remote = QueryResponse::run(&elsewhere, &data_query()).await.unwrap();
    assert_ne!(
        topic(&first, "run_a", "/imu"),
        topic(&remote, "run_a", "/imu")
    );
    assert_ne!(first, remote);
}
