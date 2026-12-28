use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::array::{
    BooleanArray, BooleanBuilder, Float64Array, Int64Array, Int64Builder, ListBuilder, RecordBatch,
    StringArray, StringBuilder,
};
use arrow::datatypes::{DataType, Field, Schema};
use mosaicod_db as db;
use mosaicod_proto::v1::query as proto_query;
use proto_query::Aggregator;
use tests::{actions, common, filter};
use tonic::Code;

/// Builds a [`RecordBatch`] with a list column (list of i64) used to test filters
/// (equal, at least on, all) against list-typed ontology columns.
fn int_list_batch(ts_start: i64, values: &[i64], list_test: &[Vec<i64>]) -> RecordBatch {
    assert_eq!(
        values.len(),
        list_test.len(),
        "values and test_list must have the same length"
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
        Field::new(
            "list_test",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, false))),
            false,
        ),
    ]));

    let timestamps: Vec<i64> = (0..values.len() as i64).map(|i| ts_start + i * 5).collect();

    // Each inner Vec becomes one list entry; values are appended element by element,
    // then append(true) closes the current list and moves to the next row.
    let mut list_builder = ListBuilder::new(Int64Builder::new()).with_field(Field::new(
        "item",
        DataType::Int64,
        false,
    ));

    for row in list_test {
        for &val in row {
            list_builder.values().append_value(val);
        }
        list_builder.append(true);
    }
    let list_array = list_builder.finish();

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(timestamps)) as ArrayRef,
            Arc::new(Int64Array::from(values.to_vec())) as ArrayRef,
            Arc::new(list_array) as ArrayRef,
        ],
    )
    .unwrap()
}

fn string_list_batch(ts_start: i64, values: &[i64], list_test: &[Vec<&str>]) -> RecordBatch {
    assert_eq!(values.len(), list_test.len());

    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
        Field::new(
            "list_test",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, false))),
            false,
        ),
    ]));

    let timestamps: Vec<i64> = (0..values.len() as i64).map(|i| ts_start + i * 5).collect();

    let mut list_builder = ListBuilder::new(StringBuilder::new()).with_field(Field::new(
        "item",
        DataType::Utf8,
        false,
    ));

    for row in list_test {
        for &val in row {
            list_builder.values().append_value(val);
        }
        list_builder.append(true);
    }
    let list_array = list_builder.finish();

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(timestamps)) as ArrayRef,
            Arc::new(Int64Array::from(values.to_vec())) as ArrayRef,
            Arc::new(list_array) as ArrayRef,
        ],
    )
    .unwrap()
}

fn struct_list_batch(ts_start: i64, readings: &[Vec<(f64, f64)>]) -> RecordBatch {
    use arrow::array::{ArrayBuilder, Float64Builder, StructBuilder};

    let struct_fields: arrow::datatypes::Fields = vec![
        Field::new("x", DataType::Float64, false),
        Field::new("y", DataType::Float64, false),
    ]
    .into();

    let mut list_builder = ListBuilder::new(StructBuilder::new(
        struct_fields.clone(),
        vec![
            Box::new(Float64Builder::new()) as Box<dyn ArrayBuilder>,
            Box::new(Float64Builder::new()) as Box<dyn ArrayBuilder>,
        ],
    ))
    .with_field(Arc::new(Field::new(
        "item",
        DataType::Struct(struct_fields.clone()),
        false,
    )));

    for row in readings {
        for (x, y) in row {
            let sb = list_builder.values();
            sb.field_builder::<Float64Builder>(0)
                .unwrap()
                .append_value(*x);
            sb.field_builder::<Float64Builder>(1)
                .unwrap()
                .append_value(*y);
            sb.append(true);
        }
        list_builder.append(true);
    }

    let list_array = list_builder.finish();
    let n = readings.len();
    let timestamps: Vec<i64> = (0..n as i64).map(|i| ts_start + i * 5).collect();

    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new(
            "readings",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(struct_fields),
                false,
            ))),
            false,
        ),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(timestamps)) as ArrayRef,
            Arc::new(list_array) as ArrayRef,
        ],
    )
    .unwrap()
}

fn bool_list_batch(ts_start: i64, values: &[i64], list_test: &[Vec<bool>]) -> RecordBatch {
    assert_eq!(
        values.len(),
        list_test.len(),
        "values and test_list must have the same length"
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
        Field::new(
            "list_test",
            DataType::List(Arc::new(Field::new("item", DataType::Boolean, false))),
            false,
        ),
    ]));

    let timestamps: Vec<i64> = (0..values.len() as i64).map(|i| ts_start + i * 5).collect();

    let mut list_builder = ListBuilder::new(BooleanBuilder::new()).with_field(Field::new(
        "item",
        DataType::Boolean,
        false,
    ));

    for row in list_test {
        for &val in row {
            list_builder.values().append_value(val);
        }
        list_builder.append(true);
    }
    let list_array = list_builder.finish();

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(timestamps)) as ArrayRef,
            Arc::new(Int64Array::from(values.to_vec())) as ArrayRef,
            Arc::new(list_array) as ArrayRef,
        ],
    )
    .unwrap()
}

fn struct_bool_list_batch(ts_start: i64, readings: &[Vec<bool>]) -> RecordBatch {
    use arrow::array::{ArrayBuilder, StructBuilder};

    let struct_fields: arrow::datatypes::Fields =
        vec![Field::new("active", DataType::Boolean, false)].into();

    let mut list_builder = ListBuilder::new(StructBuilder::new(
        struct_fields.clone(),
        vec![Box::new(BooleanBuilder::new()) as Box<dyn ArrayBuilder>],
    ))
    .with_field(Arc::new(Field::new(
        "item",
        DataType::Struct(struct_fields.clone()),
        false,
    )));

    for row in readings {
        for active in row {
            let sb = list_builder.values();
            sb.field_builder::<BooleanBuilder>(0)
                .unwrap()
                .append_value(*active);
            sb.append(true);
        }
        list_builder.append(true);
    }

    let list_array = list_builder.finish();
    let n = readings.len();
    let timestamps: Vec<i64> = (0..n as i64).map(|i| ts_start + i * 5).collect();

    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new(
            "readings",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(struct_fields),
                false,
            ))),
            false,
        ),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(timestamps)) as ArrayRef,
            Arc::new(list_array) as ArrayRef,
        ],
    )
    .unwrap()
}

fn int_batch(ts_start: i64, values: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let timestamps: Vec<i64> = (0..values.len() as i64).map(|i| ts_start + i * 5).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(timestamps)),
            Arc::new(Int64Array::from(values.to_vec())),
        ],
    )
    .unwrap()
}

fn nullable_int_batch(ts_start: i64, values: Vec<Option<i64>>) -> RecordBatch {
    let n = values.len();
    let timestamps: Vec<i64> = (0..n as i64).map(|i| ts_start + i * 5).collect();
    nullable_int_batch_at(timestamps, values)
}

fn nullable_int_batch_at(timestamps: Vec<i64>, values: Vec<Option<i64>>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new("value", DataType::Int64, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(timestamps)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .unwrap()
}

fn nullable_float_batch(ts_start: i64, values: Vec<Option<f64>>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new("value", DataType::Float64, true),
    ]));
    let timestamps: Vec<i64> = (0..values.len() as i64).map(|i| ts_start + i * 5).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(timestamps)),
            Arc::new(Float64Array::from(values)),
        ],
    )
    .unwrap()
}

fn string_batch(ts_start: i64, values: &[&str]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let timestamps: Vec<i64> = (0..values.len() as i64).map(|i| ts_start + i * 5).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(timestamps)),
            Arc::new(StringArray::from(values.to_vec())),
        ],
    )
    .unwrap()
}

fn bool_batch(ts_start: i64, values: &[bool]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new("flag", DataType::Boolean, false),
    ]));
    let timestamps: Vec<i64> = (0..values.len() as i64).map(|i| ts_start + i * 5).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(timestamps)),
            Arc::new(BooleanArray::from(values.to_vec())),
        ],
    )
    .unwrap()
}

fn no_value_batch(ts_start: i64, count: usize) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new("sensor_id", DataType::Int64, false),
    ]));
    let timestamps: Vec<i64> = (0..count as i64).map(|i| ts_start + i * 5).collect();
    let ids: Vec<i64> = (0..count as i64).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(timestamps)),
            Arc::new(Int64Array::from(ids)),
        ],
    )
    .unwrap()
}

/// Builds a [`RecordBatch`] with the nullable columns `a` and `b`, used to test predicates
/// on different fields of the same rows.
fn two_column_batch(ts_start: i64, a: ArrayRef, b: ArrayRef) -> RecordBatch {
    assert_eq!(a.len(), b.len(), "a and b must have the same length");

    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new("a", a.data_type().clone(), true),
        Field::new("b", b.data_type().clone(), true),
    ]));
    let timestamps: Vec<i64> = (0..a.len() as i64).map(|i| ts_start + i * 5).collect();
    RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from(timestamps)) as ArrayRef, a, b],
    )
    .unwrap()
}

async fn setup_topics(client: &mut common::Client, seq: &str, topics: Vec<(&str, RecordBatch)>) {
    actions::sequence_create(client, seq, "").await.unwrap();
    let (_, session_uuid) = actions::session_create(client, seq).await.unwrap();
    for (suffix, batch) in topics {
        let topic_name = format!("{seq}/{suffix}");
        let uuid = actions::topic_create(client, &session_uuid, &topic_name, "")
            .await
            .unwrap();
        actions::do_put(client, &uuid, &topic_name, vec![batch], false)
            .await
            .unwrap();
    }
    actions::session_finalize(client, &session_uuid)
        .await
        .unwrap();
}

fn topic_locators(items: &[mosaicod_marshal::responses::ResponseQueryItem]) -> Vec<String> {
    items
        .iter()
        .flat_map(|item| item.topics.iter().map(|t| t.locator.clone()))
        .collect()
}

async fn query_topics_by_aggregator(
    client: &mut common::Client,
    field: &str,
    aggr: proto_query::Aggregator,
    cond: proto_query::Condition,
) -> Result<Vec<String>, tonic::Status> {
    let ontology = proto_query::OntologyFilter {
        predicates: vec![proto_query::OntologyPredicate {
            field: field.to_owned(),
            aggregator: Some(aggr as i32),
            condition: Some(cond),
        }],
    };

    actions::query(
        client,
        proto_query::Filter {
            ontology: Some(ontology),
            ..Default::default()
        },
    )
    .await
    .map(|items| topic_locators(&items))
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_neq_includes_range_containing_value(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_neq";
    // Topic A: value range [1, 7], Topic B: value range [100, 106]
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[1, 2, 3, 4, 5, 6, 7])),
            (
                "topic_b",
                int_batch(20_000, &[100, 101, 102, 103, 104, 105, 106]),
            ),
        ],
    )
    .await;

    // neq 5: topic_a's range [1,7] contains 5, but its other values match -> included;
    // 5 < 100 so topic_b matches
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([("mock.value", filter::ne(5))])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "topic_a should be included (values other than 5 in range [1,7])"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "topic_b should be included (min=100 > 5)"
    );

    // neq 50: both ranges entirely exclude 50 (max=7 < 50, min=100 > 50)
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([("mock.value", filter::ne(50))])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "topic_a should be included (max=7 < 50)"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "topic_b should be included (min=100 > 50)"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_exist_returns_topic_with_column(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_ex";
    // topic_with: has a "value" column; topic_without: has "sensor_id" but no "value"
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_with", int_batch(10_000, &[1, 2, 3])),
            ("topic_without", no_value_batch(20_000, 3)),
        ],
    )
    .await;

    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([("mock.value", filter::ex())])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);

    assert!(
        locators.contains(&format!("{seq}/topic_with")),
        "topic_with should be included (has mock.value)"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_without")),
        "topic_without should be excluded (no mock.value column)"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_exist_works_on_text_column(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_ex_text";
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_with", string_batch(10_000, &["alpha", "beta"])),
            ("topic_without", int_batch(20_000, &[1, 2])),
        ],
    )
    .await;

    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([("mock.name", filter::ex())])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);

    assert!(
        locators.contains(&format!("{seq}/topic_with")),
        "topic_with should be included (has mock.name)"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_without")),
        "topic_without should be excluded (no mock.name column)"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_not_exist_returns_chunks_with_nulls(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_nex";
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_nonull", int_batch(10_000, &[1, 2, 3])),
            (
                "topic_withnull",
                nullable_int_batch(20_000, vec![Some(1), None, Some(3)]),
            ),
        ],
    )
    .await;

    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([("mock.value", filter::nex())])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);

    assert!(
        !locators.contains(&format!("{seq}/topic_nonull")),
        "topic_nonull should be excluded (null_count = 0, column definitely has non-null values)"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_withnull")),
        "topic_withnull should be included (null_count > 0)"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_in_returns_chunks_overlapping_any_value(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_in";
    // topic_a: value range [1, 7]; topic_b: value range [100, 106]
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[1, 2, 3, 4, 5, 6, 7])),
            (
                "topic_b",
                int_batch(20_000, &[100, 101, 102, 103, 104, 105, 106]),
            ),
        ],
    )
    .await;

    // [5, 103]: 5 is in [1,7] and 103 is in [100,106] -> both match
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.value",
                filter::is_in([5, 103]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "topic_a should match (5 is in range [1,7])"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "topic_b should match (103 is in range [100,106])"
    );

    // [50]: not in [1,7] and not in [100,106] -> no match
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.value",
                filter::is_in([50]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "topic_a should not match (50 not in [1,7])"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "topic_b should not match (50 not in [100,106])"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_in_single_value_acts_like_eq(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_in_single";
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[1, 2, 3])),
            ("topic_b", int_batch(20_000, &[10, 20, 30])),
        ],
    )
    .await;

    // [2]: in [1,3] but not in [10,30]
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.value",
                filter::is_in([2]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(locators.contains(&format!("{seq}/topic_a")));
    assert!(!locators.contains(&format!("{seq}/topic_b")));

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_eq_with_many_chunks_per_topic(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    // Every batch is stored as its own chunk. All the chunks contain 5 in their
    // [min, max] range, so they all survive the pruning and are read.
    let seq = "seq_many_chunks";
    let topics = [
        // 5 in every chunk
        (
            "topic_a",
            vec![int_batch(0, &[5, 6]), int_batch(100, &[4, 5])],
        ),
        // 5 only in the last chunk
        ("topic_b", vec![int_batch(0, &[1, 9]), int_batch(100, &[5])]),
        // 5 in no chunk
        (
            "topic_c",
            vec![int_batch(0, &[1, 9]), int_batch(100, &[3, 7])],
        ),
    ];

    actions::sequence_create(&mut client, seq, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, seq).await.unwrap();
    for (suffix, batches) in topics {
        let topic_name = format!("{seq}/{suffix}");
        let uuid = actions::topic_create(&mut client, &session_uuid, &topic_name, "")
            .await
            .unwrap();
        actions::do_put(&mut client, &uuid, &topic_name, batches, false)
            .await
            .unwrap();
    }
    actions::session_finalize(&mut client, &session_uuid)
        .await
        .unwrap();

    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([("mock.value", filter::eq(5))])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut locators = topic_locators(&items);
    locators.sort();
    assert_eq!(
        locators,
        vec![format!("{seq}/topic_a"), format!("{seq}/topic_b")]
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_match_filters_by_regex(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_match";
    setup_topics(
        &mut client,
        seq,
        vec![
            (
                "topic_truck",
                string_batch(10_000, &["truck_scania", "truck_volvo"]),
            ),
            ("topic_car", string_batch(20_000, &["ferrari", "porsche"])),
        ],
    )
    .await;

    // "truck*" should match only topic_truck
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.name",
                filter::matches("truck*"),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_truck")),
        "topic_truck should match '^truck'"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_car")),
        "topic_car should not match '^truck'"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_match_excludes_topics_without_column(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_match_nocol";
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_with_name", string_batch(10_000, &["truck_scania"])),
            ("topic_no_name", int_batch(20_000, &[1, 2, 3])),
        ],
    )
    .await;

    // "?*" is the pattern to match a non-empty name.
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.name",
                filter::matches("?*"),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);

    assert!(locators.contains(&format!("{seq}/topic_with_name")));
    assert!(!locators.contains(&format!("{seq}/topic_no_name")));

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_in_unnest_no_false_positives(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_in_unnest";
    // topic_a: [1,7],  topic_b: [100,106]
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[1, 2, 3, 4, 5, 6, 7])),
            (
                "topic_b",
                int_batch(20_000, &[100, 101, 102, 103, 104, 105, 106]),
            ),
        ],
    )
    .await;

    // [3, 200]: 3 hits topic_a's range, 200 is outside both ranges.
    // topic_b must NOT be included even though 100 <= 200 and 106 >= 3.
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.value",
                filter::is_in([3, 200]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "topic_a should match (3 is in [1,7])"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "topic_b must not match: neither 3 nor 200 falls in [100,106]"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_in_text_values(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_in_text";
    // topic_vehicles: ["car", "truck", "bus"], topic_animals: ["cat", "dog", "fox"]
    setup_topics(
        &mut client,
        seq,
        vec![
            (
                "topic_vehicles",
                string_batch(10_000, &["bus", "car", "truck"]),
            ),
            (
                "topic_animals",
                string_batch(20_000, &["cat", "dog", "fox"]),
            ),
        ],
    )
    .await;

    // ["truck", "dog"]: each value hits exactly one topic
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.name",
                filter::is_in(["truck", "dog"]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_vehicles")),
        "topic_vehicles should match ('truck' in ['bus','car','truck'])"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_animals")),
        "topic_animals should match ('dog' in ['cat','dog','fox'])"
    );

    // ["zebra"]: no topic has this value
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.name",
                filter::is_in(["zebra"]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(locators.is_empty(), "no topic should match 'zebra'");

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_neq_boundary_values(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_neq_boundary";
    // topic_a: [5, 10], topic_b: every value is 7 (min = max = 7)
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[5, 6, 7, 8, 9, 10])),
            ("topic_b", int_batch(20_000, &[7, 7, 7])),
        ],
    )
    .await;

    // neq 5: equal to topic_a's min, but its other values match -> included
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([("mock.value", filter::ne(5))])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        topic_locators(&items).contains(&format!("{seq}/topic_a")),
        "topic_a should be included ($neq min=5, values 6..=10 match)"
    );

    // neq 10: equal to topic_a's max, but its other values match -> included
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([("mock.value", filter::ne(10))])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        topic_locators(&items).contains(&format!("{seq}/topic_a")),
        "topic_a should be included ($neq max=10, values 5..=9 match)"
    );

    // neq 4 : range [5,10] -> included
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([("mock.value", filter::ne(4))])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        topic_locators(&items).contains(&format!("{seq}/topic_a")),
        "topic_a should be included ($neq 4, range [5,10] is entirely above 4)"
    );

    // neq 11: range [5,10] -> included
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([("mock.value", filter::ne(11))])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        topic_locators(&items).contains(&format!("{seq}/topic_a")),
        "topic_a should be included ($neq 11, range [5,10] is entirely below 11)"
    );

    // neq 7: topic_a has values other than 7 -> included; every value of topic_b is 7 -> excluded
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([("mock.value", filter::ne(7))])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "topic_a should be included ($neq 7, range [5,10] has other values)"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "topic_b should be excluded ($neq 7, every value is 7)"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_combined_in_and_geq(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_combined";
    // topic_low:  values [1, 2, 3]
    // topic_mid:  values [5, 6, 7]
    // topic_high: values [20, 21, 22]
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_low", int_batch(10_000, &[1, 2, 3])),
            ("topic_mid", int_batch(20_000, &[5, 6, 7])),
            ("topic_high", int_batch(30_000, &[20, 21, 22])),
        ],
    )
    .await;

    // $in [2, 6, 21] AND $geq 5: $in selects all three, $geq 5 prunes topic_low (max=3 < 5)
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([
                ("mock.value", filter::is_in([2, 6, 21])),
                ("mock.value", filter::ge(5)),
            ])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_low")),
        "topic_low should be excluded ($geq 5 prunes max=3)"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_mid")),
        "topic_mid should be included (6 in $in list and max=7 >= 5)"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_high")),
        "topic_high should be included (21 in $in list and min=20 >= 5)"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_any_eq(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_eq";

    setup_topics(
        &mut client,
        seq,
        vec![
            (
                "topic_a",
                int_list_batch(
                    10_000,
                    &[1, 2, 3],
                    &[vec![1, 2, 3], vec![3, 4, 5], vec![6, 7, 8]],
                ),
            ),
            ("topic_b", int_batch(20_000, &[100, 101, 102])),
        ],
    )
    .await;

    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::eq(5),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "topic_a should be included (value 5 appears in one of its lists)"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "topic_b should be excluded (no list_test column)"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_any_neq(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_any_neq";
    // topic_a: [5,5,5] — every element equals 5, so no element != 5
    // topic_b: [1,2,3] — all elements != 5 (max=3 < 5, so DB also passes it through)
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_list_batch(10_000, &[1], &[vec![5, 5, 5]])),
            ("topic_b", int_list_batch(20_000, &[2], &[vec![1, 2, 3]])),
        ],
    )
    .await;

    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::ne(5),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "topic_a should be excluded (all elements are 5, none != 5)"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "topic_b should be included (elements [1,2,3] all satisfy != 5)"
    );

    // [5,5,5] has no element equal to 3 -> all elements satisfy != 3 -> at least one does
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::ne(3),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "topic_a should be included (elements [5,5,5] all satisfy != 3)"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_any_ordering(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_any_ord";
    // topic_a elements: [1, 2, 3] (min=1, max=3)
    // topic_b elements: [10, 20, 30] (min=10, max=30)
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_list_batch(10_000, &[1], &[vec![1, 2, 3]])),
            ("topic_b", int_list_batch(20_000, &[2], &[vec![10, 20, 30]])),
        ],
    )
    .await;

    macro_rules! query_locs {
        ($client:expr, $cond:expr) => {{
            let items = actions::query(
                $client,
                proto_query::Filter {
                    ontology: Some(filter::ontology_filter([("mock.list_test[?]", $cond)])),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            topic_locators(&items)
        }};
    }

    // $gt v: any element > v — DataFusion: array_max(arr) > v
    let locs = query_locs!(&mut client, filter::gt(25));
    assert!(
        !locs.contains(&format!("{seq}/topic_a")),
        "$gt 25: max(a)=3, excluded"
    );
    assert!(
        locs.contains(&format!("{seq}/topic_b")),
        "$gt 25: max(b)=30 > 25, included"
    );

    let locs = query_locs!(&mut client, filter::gt(30));
    assert!(
        !locs.contains(&format!("{seq}/topic_a")),
        "$gt 30: excluded"
    );
    assert!(
        !locs.contains(&format!("{seq}/topic_b")),
        "$gt 30: max(b)=30 not > 30, excluded"
    );

    // $geq v: any element >= v — DataFusion: array_max(arr) >= v
    let locs = query_locs!(&mut client, filter::ge(30));
    assert!(
        !locs.contains(&format!("{seq}/topic_a")),
        "$geq 30: max(a)=3, excluded"
    );
    assert!(
        locs.contains(&format!("{seq}/topic_b")),
        "$geq 30: max(b)=30 >= 30, included"
    );

    let locs = query_locs!(&mut client, filter::ge(31));
    assert!(
        !locs.contains(&format!("{seq}/topic_a")),
        "$geq 31: excluded"
    );
    assert!(
        !locs.contains(&format!("{seq}/topic_b")),
        "$geq 31: max(b)=30 < 31, excluded"
    );

    // $lt v: any element < v — DataFusion: array_min(arr) < v
    let locs = query_locs!(&mut client, filter::lt(2));
    assert!(
        locs.contains(&format!("{seq}/topic_a")),
        "$lt 2: min(a)=1 < 2, included"
    );
    assert!(
        !locs.contains(&format!("{seq}/topic_b")),
        "$lt 2: min(b)=10, excluded"
    );

    let locs = query_locs!(&mut client, filter::lt(1));
    assert!(
        !locs.contains(&format!("{seq}/topic_a")),
        "$lt 1: min(a)=1 not < 1, excluded"
    );
    assert!(!locs.contains(&format!("{seq}/topic_b")), "$lt 1: excluded");

    // $leq v: any element <= v — DataFusion: array_min(arr) <= v
    let locs = query_locs!(&mut client, filter::le(1));
    assert!(
        locs.contains(&format!("{seq}/topic_a")),
        "$leq 1: min(a)=1 <= 1, included"
    );
    assert!(
        !locs.contains(&format!("{seq}/topic_b")),
        "$leq 1: min(b)=10, excluded"
    );

    let locs = query_locs!(&mut client, filter::le(0));
    assert!(
        !locs.contains(&format!("{seq}/topic_a")),
        "$leq 0: excluded"
    );
    assert!(
        !locs.contains(&format!("{seq}/topic_b")),
        "$leq 0: excluded"
    );

    // Sanity: both topics have elements > 0
    let locs = query_locs!(&mut client, filter::gt(0));
    assert!(
        locs.contains(&format!("{seq}/topic_a")),
        "$gt 0: topic_a included"
    );
    assert!(
        locs.contains(&format!("{seq}/topic_b")),
        "$gt 0: topic_b included"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_any_between(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_any_between";
    // topic_a elements: [1, 2, 3], topic_b elements: [10, 20, 30]
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_list_batch(10_000, &[1], &[vec![1, 2, 3]])),
            ("topic_b", int_list_batch(20_000, &[2], &[vec![10, 20, 30]])),
        ],
    )
    .await;

    // [5, 9]: gap between both topics — neither has an element in [5, 9]
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::between([5, 9]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "$between [5,9]: topic_a excluded"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "$between [5,9]: topic_b excluded"
    );

    // [5, 15]: only topic_b has element 10 in range
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::between([5, 15]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "$between [5,15]: topic_a excluded"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "$between [5,15]: topic_b included (10 in [5,15])"
    );

    // [2, 12]: both have an element in range (2 for a, 10 for b)
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::between([2, 12]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "$between [2,12]: topic_a included (2 in range)"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "$between [2,12]: topic_b included (10 in range)"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_any_in(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_any_in";
    // topic_a elements: [1, 2, 3], topic_b elements: [10, 20, 30]
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_list_batch(10_000, &[1], &[vec![1, 2, 3]])),
            ("topic_b", int_list_batch(20_000, &[2], &[vec![10, 20, 30]])),
        ],
    )
    .await;

    // Neither topic has 5 or 7
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::is_in([5, 7]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "$in [5,7]: topic_a excluded"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "$in [5,7]: topic_b excluded"
    );

    // topic_a has 2, topic_b has neither 2 nor 99
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::is_in([2, 99]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "$in [2,99]: topic_a has 2, included"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "$in [2,99]: topic_b excluded"
    );

    // Both match: topic_a has 3, topic_b has 10
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::is_in([3, 10]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "$in [3,10]: topic_a has 3, included"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "$in [3,10]: topic_b has 10, included"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_all_eq(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_all_eq";
    // topic_a: [7,7,7] — all elements equal 7 (min=max=7)
    // topic_b: [1,2,3] — mixed elements
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_list_batch(10_000, &[1], &[vec![7, 7, 7]])),
            ("topic_b", int_list_batch(20_000, &[2], &[vec![1, 2, 3]])),
        ],
    )
    .await;

    // $eq 7
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[!]",
                filter::eq(7),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "topic_a should be included (all elements are 7)"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "topic_b should be excluded (elements [1,2,3] not all equal 7)"
    );

    // $eq 2: no list is uniformly 2
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[!]",
                filter::eq(2),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "$eq 2: topic_a excluded"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "$eq 2: topic_b excluded"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_all_neq(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_all_neq";
    // topic_a: [1,2,3], topic_b: [4,5,6]
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_list_batch(10_000, &[1], &[vec![1, 2, 3]])),
            ("topic_b", int_list_batch(20_000, &[2], &[vec![4, 5, 6]])),
        ],
    )
    .await;

    // $neq 9: neither topic contains 9
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[!]",
                filter::ne(9),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "$neq 9: topic_a included"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "$neq 9: topic_b included"
    );

    // $neq 2: topic_a contains 2 -> excluded; topic_b has no 2 -> included
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[!]",
                filter::ne(2),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "$neq 2: topic_a has 2, excluded"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "$neq 2: topic_b has no 2, included"
    );

    // $neq 5: topic_a has no 5 -> included; topic_b contains 5 -> excluded
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[!]",
                filter::ne(5),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "$neq 5: topic_a has no 5, included"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "$neq 5: topic_b has 5, excluded"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_all_ordering(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_all_ord";
    // topic_a elements: [1, 2, 3] (min=1, max=3)
    // topic_b elements: [10, 20, 30] (min=10, max=30)
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_list_batch(10_000, &[1], &[vec![1, 2, 3]])),
            ("topic_b", int_list_batch(20_000, &[2], &[vec![10, 20, 30]])),
        ],
    )
    .await;

    macro_rules! query_locs {
        ($client:expr, $cond:expr) => {{
            let items = actions::query(
                $client,
                proto_query::Filter {
                    ontology: Some(filter::ontology_filter([("mock.list_test[!]", $cond)])),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            topic_locators(&items)
        }};
    }

    // $gt v: all elements > v — DataFusion: array_min(arr) > v
    let locs = query_locs!(&mut client, filter::gt(9));
    assert!(
        !locs.contains(&format!("{seq}/topic_a")),
        "$gt 9: min(a)=1, excluded"
    );
    assert!(
        locs.contains(&format!("{seq}/topic_b")),
        "$gt 9: min(b)=10 > 9, included"
    );

    let locs = query_locs!(&mut client, filter::gt(10));
    assert!(
        !locs.contains(&format!("{seq}/topic_a")),
        "$gt 10: excluded"
    );
    assert!(
        !locs.contains(&format!("{seq}/topic_b")),
        "$gt 10: min(b)=10 not > 10, excluded"
    );

    // $geq v: all elements >= v — DataFusion: array_min(arr) >= v
    let locs = query_locs!(&mut client, filter::ge(10));
    assert!(
        !locs.contains(&format!("{seq}/topic_a")),
        "$geq 10: min(a)=1, excluded"
    );
    assert!(
        locs.contains(&format!("{seq}/topic_b")),
        "$geq 10: min(b)=10 >= 10, included"
    );

    let locs = query_locs!(&mut client, filter::ge(1));
    assert!(
        locs.contains(&format!("{seq}/topic_a")),
        "$geq 1: min(a)=1 >= 1, included"
    );
    assert!(
        locs.contains(&format!("{seq}/topic_b")),
        "$geq 1: min(b)=10 >= 1, included"
    );

    // $lt v: all elements < v
    let locs = query_locs!(&mut client, filter::lt(5));
    assert!(
        locs.contains(&format!("{seq}/topic_a")),
        "$lt 5: max(a)=3 < 5, included"
    );
    assert!(
        !locs.contains(&format!("{seq}/topic_b")),
        "$lt 5: max(b)=30, excluded"
    );

    let locs = query_locs!(&mut client, filter::lt(3));
    assert!(
        !locs.contains(&format!("{seq}/topic_a")),
        "$lt 3: max(a)=3 not < 3, excluded"
    );
    assert!(!locs.contains(&format!("{seq}/topic_b")), "$lt 3: excluded");

    // $leq v: all elements <= v
    let locs = query_locs!(&mut client, filter::le(3));
    assert!(
        locs.contains(&format!("{seq}/topic_a")),
        "$leq 3: max(a)=3 <= 3, included"
    );
    assert!(
        !locs.contains(&format!("{seq}/topic_b")),
        "$leq 3: max(b)=30, excluded"
    );

    let locs = query_locs!(&mut client, filter::le(0));
    assert!(
        !locs.contains(&format!("{seq}/topic_a")),
        "$leq 0: excluded"
    );
    assert!(
        !locs.contains(&format!("{seq}/topic_b")),
        "$leq 0: excluded"
    );

    // $between [a, b]: all elements in [a, b]
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[!]",
                filter::between([1, 3]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "$between [1,3]: topic_a [1,2,3] fully in range, included"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "$between [1,3]: topic_b min=10 > 3, excluded"
    );

    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[!]",
                filter::between([5, 35]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "$between [5,35]: topic_a min=1 < 5, excluded"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "$between [5,35]: topic_b [10,20,30] fully in [5,35], included"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_at_eq(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_at_eq";
    // topic_a: [10, 20, 30] — index 0->10, 1->20, 2->30
    // topic_b: [40, 50, 60] — index 0->40, 1->50, 2->60
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_list_batch(10_000, &[1], &[vec![10, 20, 30]])),
            ("topic_b", int_list_batch(20_000, &[2], &[vec![40, 50, 60]])),
        ],
    )
    .await;

    // [0] $eq 10: first element — topic_a matches, topic_b excluded
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[0]",
                filter::eq(10),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "[0]$eq 10: topic_a[0]=10, included"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "[0]$eq 10: topic_b[0]=40, excluded"
    );

    // [1] $eq 50: second element — topic_b matches, topic_a excluded
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[1]",
                filter::eq(50),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "[1]$eq 50: topic_a[1]=20, excluded"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "[1]$eq 50: topic_b[1]=50, included"
    );

    // [2] $eq 30: third element — topic_a matches, topic_b excluded
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[2]",
                filter::eq(30),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "[2]$eq 30: topic_a[2]=30, included"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "[2]$eq 30: topic_b[2]=60, excluded"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_at_ordering(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_at_ord";
    // topic_a: [10, 20, 30], topic_b: [40, 50, 60]
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_list_batch(10_000, &[1], &[vec![10, 20, 30]])),
            ("topic_b", int_list_batch(20_000, &[2], &[vec![40, 50, 60]])),
        ],
    )
    .await;

    // [1] $gt 45: topic_a[1]=20 not > 45; topic_b[1]=50 > 45
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[1]",
                filter::gt(45),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "[1]$gt 45: topic_a[1]=20, excluded"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "[1]$gt 45: topic_b[1]=50, included"
    );

    // [0] $leq 10: topic_a[0]=10 <= 10; topic_b[0]=40 not <= 10
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[0]",
                filter::le(10),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "[0]$leq 10: topic_a[0]=10, included"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "[0]$leq 10: topic_b[0]=40, excluded"
    );

    // [2] $between [25, 35]: topic_a[2]=30 in [25,35]; topic_b[2]=60 not
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[2]",
                filter::between([25, 35]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "[2]$between [25,35]: topic_a[2]=30, included"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "[2]$between [25,35]: topic_b[2]=60, excluded"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_at_outside(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_at_outside";
    // topic_a: [10, 20, 30], topic_b: [40, 50, 60]
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_list_batch(10_000, &[1], &[vec![10, 20, 30]])),
            ("topic_b", int_list_batch(20_000, &[2], &[vec![40, 50, 60]])),
        ],
    )
    .await;

    // [2] $outside [25, 35]: strict complement of the [2] $between [25, 35] case.
    // topic_a[2]=30 is inside [25,35] -> excluded; topic_b[2]=60 > 35 -> included.
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[2]",
                filter::outside([25, 35]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "[2]$outside [25,35]: topic_a[2]=30 inside, excluded"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "[2]$outside [25,35]: topic_b[2]=60 > 35, included"
    );

    // [1] $outside [45, 55]: topic_a[1]=20 < 45 -> included; topic_b[1]=50 inside -> excluded.
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[1]",
                filter::outside([45, 55]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "[1]$outside [45,55]: topic_a[1]=20 < 45, included"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "[1]$outside [45,55]: topic_b[1]=50 inside, excluded"
    );

    // [0] $outside [5, 100]: both first elements are inside the wide range -> both excluded.
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[0]",
                filter::outside([5, 100]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "[0]$outside [5,100]: topic_a[0]=10 inside, excluded"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "[0]$outside [5,100]: topic_b[0]=40 inside, excluded"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_list_db_pruning(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_list_pruning";
    // Elements span [1, 30] — DB stores min_element=1, max_element=30
    setup_topics(
        &mut client,
        seq,
        vec![(
            "topic_a",
            int_list_batch(10_000, &[1, 2], &[vec![1, 15, 30], vec![5, 10, 20]]),
        )],
    )
    .await;

    // Values at the element range boundaries are found
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::eq(1),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        !topic_locators(&items).is_empty(),
        "$eq 1: element 1 at boundary, should be found"
    );

    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::eq(30),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        !topic_locators(&items).is_empty(),
        "$eq 30: element 30 at boundary, should be found"
    );

    // Values outside element range [1, 30]
    // v=0: 1 <= 0 is false -> chunk excluded at DB level
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::eq(0),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        topic_locators(&items).is_empty(),
        "$eq 0: below element range [1,30], chunk pruned"
    );

    // v=99: 30 >= 99 is false -> chunk excluded at DB level
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::eq(99),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        topic_locators(&items).is_empty(),
        "$eq 99: above element range [1,30], chunk pruned"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_any_match(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_any_match";
    // topic_a: strings starting with 'a' and 'b'
    // topic_b: strings with no 'a' prefix
    setup_topics(
        &mut client,
        seq,
        vec![
            (
                "topic_a",
                string_list_batch(10_000, &[1], &[vec!["apple", "banana", "cherry"]]),
            ),
            (
                "topic_b",
                string_list_batch(20_000, &[2], &[vec!["dog", "cat", "fish"]]),
            ),
        ],
    )
    .await;

    // "a*": topic_a has "apple" -> included; topic_b has none starting with 'a' -> excluded
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::matches("a*"),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        r#"$match "a*": topic_a has "apple", included"#
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        r#"$match "a*": topic_b has no element starting with 'a', excluded"#
    );

    // "d*": topic_b has "dog" -> included; topic_a has none starting with 'd' -> excluded
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::matches("d*"),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        r#"$match "d*": topic_a excluded"#
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        r#"$match "d*": topic_b has "dog", included"#
    );

    // "*a*": both have an element containing 'a' ("banana"/"apple" for a, "cat" for b)
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::matches("*a*"),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        r#"$match "*a*": topic_a has "apple"/"banana", included"#
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        r#"$match "*a*": topic_b has "cat", included"#
    );

    // "z*": no element in either topic starts with 'z' -> both excluded
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::matches("z*"),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        r#"$match "z*": topic_a excluded"#
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        r#"$match "z*": topic_b excluded"#
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_all_match(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_all_match";
    // topic_a: all elements start with 'a'
    // topic_b: mixed — not all start with 'a'
    setup_topics(
        &mut client,
        seq,
        vec![
            (
                "topic_a",
                string_list_batch(10_000, &[1], &[vec!["ant", "arrow", "alpha"]]),
            ),
            (
                "topic_b",
                string_list_batch(20_000, &[2], &[vec!["cat", "dog", "ant"]]),
            ),
        ],
    )
    .await;

    // "a": topic_a all match; topic_b has "cat"/"dog" that don't -> excluded
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[!]",
                filter::matches("a*"),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        r#"$match "a": topic_a all start with 'a', included"#
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        r#"$match "a": topic_b has "cat"/"dog", excluded"#
    );

    // "?*": matches any non-empty string -> all elements in both topics match
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[!]",
                filter::matches("?*"),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        r#"$match "?*": topic_a included"#
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        r#"$match "?*": topic_b included"#
    );

    // "z*": no element starts with 'z' -> NOT all elements match -> both excluded
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[!]",
                filter::matches("z*"),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        r#"$match "z*": topic_a excluded"#
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        r#"$match "z*": topic_b excluded"#
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_list_of_struct_any(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_list_of_struct_any";

    // topic_a: readings = [{x: 1.0, y: 10.0}]
    // topic_b: readings = [{x: 5.0, y: 50.0}]
    setup_topics(
        &mut client,
        seq,
        vec![
            (
                "topic_a",
                struct_list_batch(10_000, &[vec![(1.0_f64, 10.0_f64)]]),
            ),
            (
                "topic_b",
                struct_list_batch(20_000, &[vec![(5.0_f64, 50.0_f64)]]),
            ),
        ],
    )
    .await;

    // x > 3.0: topic_b (x=5.0) included, topic_a (x=1.0) excluded
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.readings[?].x",
                filter::gt(3.0),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "topic_b should be included (x=5.0 > 3.0)"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "topic_a should be excluded (x=1.0 not > 3.0)"
    );

    // y < 20.0: topic_a (y=10.0) included, topic_b (y=50.0) excluded
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.readings[?].y",
                filter::lt(20.0),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "topic_a should be included (y=10.0 < 20.0)"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "topic_b should be excluded (y=50.0 not < 20.0)"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_duplicate_specifier_is_rejected(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let err = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.a[?].b[!].c",
                filter::eq(1),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();

    assert_eq!(err.code(), Code::InvalidArgument);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_invalid_specifier_syntax_is_rejected(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let err = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.readings[abc]",
                filter::eq(1),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();

    assert_eq!(err.code(), Code::InvalidArgument);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_nested_list_is_unsupported(pool: db::testing::Pool) {
    use arrow::array::Array;

    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let mut list_builder = ListBuilder::new(ListBuilder::new(Int64Builder::new()));
    for inner in [[1, 2], [3, 4]] {
        for v in inner {
            list_builder.values().values().append_value(v);
        }
        list_builder.values().append(true);
    }
    list_builder.append(true);
    let list_array = list_builder.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
        Field::new("list_test", list_array.data_type().clone(), true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![10_000_i64])) as ArrayRef,
            Arc::new(Int64Array::from(vec![1_i64])) as ArrayRef,
            Arc::new(list_array) as ArrayRef,
        ],
    )
    .unwrap();

    setup_topics(&mut client, "seq_nested_list", vec![("topic_a", batch)]).await;

    let err = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::gt(0),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();

    assert_eq!(err.code(), Code::InvalidArgument);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_plain_list_eq(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_plain_eq";
    // topic_a: rows [1,2,3] and [3,4,5] -> included when queried with [3,4,5]
    // topic_b: [10,20,30] -> excluded
    setup_topics(
        &mut client,
        seq,
        vec![
            (
                "topic_a",
                int_list_batch(10_000, &[1, 2], &[vec![1, 2, 3], vec![3, 4, 5]]),
            ),
            ("topic_b", int_list_batch(20_000, &[1], &[vec![10, 20, 30]])),
        ],
    )
    .await;

    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test",
                filter::eq([3, 4, 5]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "topic_a should be included (has row [3,4,5])"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "topic_b should be excluded ([10,20,30] != [3,4,5])"
    );

    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test",
                filter::eq([99, 100, 200]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(
        topic_locators(&items).is_empty(),
        "no topic matches $eq [99,100,200]"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_plain_list_neq(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_plain_neq";
    // topic_a: [1,2,3] — not equal to [3,5,7] -> included
    // topic_b: [3,5,7] — equal to [3,5,7] -> excluded
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_list_batch(10_000, &[1], &[vec![1, 2, 3]])),
            ("topic_b", int_list_batch(20_000, &[1], &[vec![3, 5, 7]])),
        ],
    )
    .await;

    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test",
                filter::ne([3, 5, 7]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "topic_a should be included ([1,2,3] != [3,5,7])"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "topic_b should be excluded ([3,5,7] == [3,5,7])"
    );

    // [99,100,200] matches neither list -> $neq includes all
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test",
                filter::ne([99, 100, 200]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "$neq [99,100,200]: topic_a included"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "$neq [99,100,200]: topic_b included"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_plain_list_eq_over_max_size_is_rejected(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_plain_eq_over_max";
    setup_topics(
        &mut client,
        seq,
        vec![("topic_a", int_list_batch(10_000, &[1], &[vec![1, 2, 3]]))],
    )
    .await;

    // The default `max_size_plain_list_eq` is 1024; a 1025-element literal exceeds it
    // and must be rejected instead of silently dropping the filter.
    let big_list: Vec<i64> = (0..1025).collect();
    let err = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test",
                filter::eq(big_list),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();

    assert_eq!(err.code(), Code::InvalidArgument);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_plain_list_bool_eq(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_plain_bool_eq";
    // topic_a: [true, false, true] -> matches $eq [true, false, true]
    // topic_b: [false, false]      -> excluded (different content/length)
    setup_topics(
        &mut client,
        seq,
        vec![
            (
                "topic_a",
                bool_list_batch(10_000, &[1], &[vec![true, false, true]]),
            ),
            (
                "topic_b",
                bool_list_batch(20_000, &[1], &[vec![false, false]]),
            ),
        ],
    )
    .await;

    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test",
                filter::eq([true, false, true]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "topic_a should be included (list == [true,false,true])"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "topic_b should be excluded ([false,false] != [true,false,true])"
    );

    // $neq inverts the result.
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test",
                filter::ne([true, false, true]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "$neq: topic_a excluded (list == [true,false,true])"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "$neq: topic_b included ([false,false] != [true,false,true])"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_list_bool_specifiers(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_list_bool_spec";
    // topic_a: [true, false] -> has a true; not all true
    // topic_b: [true, true]  -> has a true; all true
    // topic_c: [false, false]-> no true; not all true
    setup_topics(
        &mut client,
        seq,
        vec![
            (
                "topic_a",
                bool_list_batch(10_000, &[1], &[vec![true, false]]),
            ),
            (
                "topic_b",
                bool_list_batch(20_000, &[1], &[vec![true, true]]),
            ),
            (
                "topic_c",
                bool_list_batch(30_000, &[1], &[vec![false, false]]),
            ),
        ],
    )
    .await;

    // [?] $eq true -> at least one element is true: topic_a, topic_b
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::eq(true),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "[?] $eq true: topic_a included (has a true)"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "[?] $eq true: topic_b included (has a true)"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_c")),
        "[?] $eq true: topic_c excluded (no true)"
    );

    // [!] $eq true -> every element is true: only topic_b
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[!]",
                filter::eq(true),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "[!] $eq true: topic_b included (all true)"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "[!] $eq true: topic_a excluded (not all true)"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_c")),
        "[!] $eq true: topic_c excluded (not all true)"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_list_of_struct_bool(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_list_of_struct_bool";
    // topic_a: readings = [{active: true}]
    // topic_b: readings = [{active: false}]
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", struct_bool_list_batch(10_000, &[vec![true]])),
            ("topic_b", struct_bool_list_batch(20_000, &[vec![false]])),
        ],
    )
    .await;

    // readings[?].active $eq true -> topic_a included, topic_b excluded
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.readings[?].active",
                filter::eq(true),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "topic_a should be included (active=true)"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "topic_b should be excluded (active=false)"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_scalar_outside(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_scalar_outside";
    // Topic A: value range [1, 7], Topic B: value range [100, 106]
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[1, 2, 3, 4, 5, 6, 7])),
            (
                "topic_b",
                int_batch(20_000, &[100, 101, 102, 103, 104, 105, 106]),
            ),
        ],
    )
    .await;

    // outside([1, 7]): matches v < 1 || v > 7.
    // topic_a has no value below 1 or above 7 -> excluded (also exercises the chunk
    // stats pre-filter: min=1, max=7 -> neither min<1 nor max>7).
    // topic_b: 100 > 7 -> included.
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.value",
                filter::outside([1, 7]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "$outside [1,7]: topic_a has no value <1 or >7, excluded"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "$outside [1,7]: topic_b min=100 > 7, included"
    );

    // outside([0, 200]): both ranges are fully inside [0, 200] -> both excluded.
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.value",
                filter::outside([0, 200]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "$outside [0,200]: topic_a fully inside, excluded"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "$outside [0,200]: topic_b fully inside, excluded"
    );

    // outside([50, 60]): topic_a all < 50, topic_b all > 60 -> both included.
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.value",
                filter::outside([50, 60]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "$outside [50,60]: topic_a values < 50, included"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "$outside [50,60]: topic_b values > 60, included"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_any_outside(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_any_outside";
    // topic_a elements: [1, 2, 3], topic_b elements: [10, 20, 30]
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_list_batch(10_000, &[1], &[vec![1, 2, 3]])),
            ("topic_b", int_list_batch(20_000, &[2], &[vec![10, 20, 30]])),
        ],
    )
    .await;

    // [?] outside([a, b]): at least one element is < a || > b.

    // outside([0, 30]): no element below 0 or above 30 in either topic -> both excluded.
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::outside([0, 30]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "$outside [0,30]: topic_a has no element outside, excluded"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "$outside [0,30]: topic_b has no element outside, excluded"
    );

    // outside([0, 25]): only topic_b has 30 > 25.
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::outside([0, 25]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        !locators.contains(&format!("{seq}/topic_a")),
        "$outside [0,25]: topic_a all in [0,25], excluded"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_b")),
        "$outside [0,25]: topic_b has 30 > 25, included"
    );

    // outside([2, 30]): only topic_a has 1 < 2.
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[?]",
                filter::outside([2, 30]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_a")),
        "$outside [2,30]: topic_a has 1 < 2, included"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_b")),
        "$outside [2,30]: topic_b all in [2,30], excluded"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_all_outside(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_all_outside";
    // [!] outside([5, 35]) means EVERY element is < 5 || > 35, i.e. no element inside [5, 35].
    setup_topics(
        &mut client,
        seq,
        vec![
            // all < 5 -> all outside -> included
            ("topic_low", int_list_batch(10_000, &[1], &[vec![1, 2, 3]])),
            // all in [5, 35] -> none outside -> excluded
            (
                "topic_mid",
                int_list_batch(20_000, &[2], &[vec![10, 20, 30]]),
            ),
            // 1 < 5 (outside) but 10 in [5, 35] (inside) -> NOT all outside -> excluded.
            (
                "topic_straddle",
                int_list_batch(30_000, &[3], &[vec![1, 10]]),
            ),
            // all > 35 -> all outside -> included
            ("topic_high", int_list_batch(40_000, &[4], &[vec![40, 50]])),
            // 1 < 5 and 40 > 35, both outside -> all outside -> included
            ("topic_split", int_list_batch(50_000, &[5], &[vec![1, 40]])),
        ],
    )
    .await;

    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.list_test[!]",
                filter::outside([5, 35]),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);

    assert!(
        locators.contains(&format!("{seq}/topic_low")),
        "$outside [5,35]: topic_low [1,2,3] all < 5, included"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_mid")),
        "$outside [5,35]: topic_mid [10,20,30] all inside, excluded"
    );
    assert!(
        !locators.contains(&format!("{seq}/topic_straddle")),
        "$outside [5,35]: topic_straddle [1,10] has 10 inside [5,35], excluded"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_high")),
        "$outside [5,35]: topic_high [40,50] all > 35, included"
    );
    assert!(
        locators.contains(&format!("{seq}/topic_split")),
        "$outside [5,35]: topic_split [1,40] both outside, included"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_text_comparison_ascii(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_text_bytewise";
    setup_topics(
        &mut client,
        seq,
        vec![("topic_lower", string_batch(10_000, &["apple"]))],
    )
    .await;

    // apple > Banana
    let items = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([(
                "mock.name",
                filter::gt("Banana"),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let locators = topic_locators(&items);
    assert!(
        locators.contains(&format!("{seq}/topic_lower")),
        "topic_lower should match ('apple' > 'Banana' bytewise)"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_max_aggregator(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_1";
    // topic_a elements: [1, 2, 3, 4, 5, 6] (min=1, max=6)
    // topic_b elements: [10, 20, 30] (min=10, max=30)
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[1, 2, 3, 4, 5, 6])),
            ("topic_b", int_batch(20_000, &[10, 20, 30])),
        ],
    )
    .await;

    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Max, filter::gt(25))
            .await
            .unwrap();
    assert!(
        !res.contains(&format!("{seq}/topic_a")),
        "$gt 25: max(a)=6, excluded"
    );

    let res = query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Max, filter::gt(3))
        .await
        .unwrap();
    assert!(
        res.contains(&format!("{seq}/topic_a")) && res.contains(&format!("{seq}/topic_b")),
        "result must contain both topics"
    );

    let res = query_topics_by_aggregator(
        &mut client,
        "mock.value",
        Aggregator::Max,
        filter::matches("ciao"),
    )
    .await
    .unwrap();
    assert!(res.is_empty());

    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Max, filter::gt(30))
            .await
            .unwrap();
    assert_eq!(res.len(), 0);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_min_aggregator(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_1";
    // topic_a elements: [1, 2, 3, 4, 5, 6] (min=1, max=6)
    // topic_b elements: [10, 20, 30] (min=10, max=30)
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[1, 2, 3, 4, 5, 6])),
            ("topic_b", int_batch(20_000, &[10, 20, 30])),
        ],
    )
    .await;

    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Min, filter::gt(25))
            .await
            .unwrap();
    assert!(res.is_empty());

    let res = query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Min, filter::gt(3))
        .await
        .unwrap();
    assert!(
        res.contains(&format!("{seq}/topic_b")),
        "result must contain topic_b"
    );

    let res = query_topics_by_aggregator(
        &mut client,
        "mock.value",
        Aggregator::Min,
        filter::matches("ciao"),
    )
    .await
    .unwrap();
    assert!(res.is_empty());

    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Min, filter::gt(30))
            .await
            .unwrap();
    assert_eq!(res.len(), 0);

    server.shutdown().await;
}
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_text_aggregator(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_text_aggr";
    // topic_a: min=apple,  max=kiwi
    // topic_b: min=banana, max=zebra
    // topic_c: min=max=Zulu
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", string_batch(10_000, &["kiwi", "apple"])),
            ("topic_b", string_batch(20_000, &["zebra", "banana"])),
            ("topic_c", string_batch(30_000, &["Zulu"])),
        ],
    )
    .await;

    // bytewise: "kiwi" < "m" ('k' < 'm'), "zebra" > "m", "Zulu" < "m" ('Z'=90 < 'm'=109)
    let res =
        query_topics_by_aggregator(&mut client, "mock.name", Aggregator::Max, filter::gt("m"))
            .await
            .unwrap();
    assert_eq!(
        res,
        vec![format!("{seq}/topic_b")],
        "only max(b)=\"zebra\" is > \"m\""
    );

    // bytewise: "apple" < "b", "banana" > "b", "Zulu" < "b" ('Z'=90 < 'b'=98)
    let res =
        query_topics_by_aggregator(&mut client, "mock.name", Aggregator::Min, filter::lt("b"))
            .await
            .unwrap();
    assert!(
        res.contains(&format!("{seq}/topic_a")) && res.contains(&format!("{seq}/topic_c")),
        "min(a)=\"apple\" and min(c)=\"Zulu\" are < \"b\", got: {res:?}"
    );
    assert_eq!(
        res.len(),
        2,
        "min(b)=\"banana\" is not < \"b\", got: {res:?}"
    );

    let res = query_topics_by_aggregator(
        &mut client,
        "mock.name",
        Aggregator::Max,
        filter::matches("z*"),
    )
    .await
    .unwrap();
    assert_eq!(
        res,
        vec![format!("{seq}/topic_b")],
        "only max(b)=\"zebra\" matches \"z*\""
    );

    let res = query_topics_by_aggregator(
        &mut client,
        "mock.name",
        Aggregator::Min,
        filter::matches("a*"),
    )
    .await
    .unwrap();
    assert_eq!(
        res,
        vec![format!("{seq}/topic_a")],
        "only min(a)=\"apple\" matches \"a*\""
    );

    let err = query_topics_by_aggregator(
        &mut client,
        "mock.name",
        Aggregator::Range,
        filter::matches("a*"),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.code(),
        Code::InvalidArgument,
        "match is not supported by range"
    );

    let err =
        query_topics_by_aggregator(&mut client, "mock.name", Aggregator::Range, filter::gt("a"))
            .await
            .unwrap_err();
    assert_eq!(
        err.code(),
        Code::InvalidArgument,
        "range is not defined on text"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_range_aggregator(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_1";
    // topic_a elements: [1, 2, 3, 4, 5, 6] (min=1, max=6)
    // topic_b elements: [10, 20, 30] (min=10, max=30)
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[1, 2, 3, 4, 5, 6])),
            ("topic_b", int_batch(20_000, &[10, 20, 30])),
        ],
    )
    .await;

    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Range, filter::gt(6))
            .await
            .unwrap();
    assert!(
        !res.contains(&format!("{seq}/topic_a")),
        "$gt 6: min(a)= 1 max(a)=6, excluded"
    );
    assert!(
        res.contains(&format!("{seq}/topic_b")),
        "$gt 6: min(b)= 10 max(a)=30, excluded"
    );

    // range(a) = 5, range(b) = 20
    let mut res = query_topics_by_aggregator(
        &mut client,
        "mock.value",
        Aggregator::Range,
        filter::outside([6, 19]),
    )
    .await
    .unwrap();
    res.sort();
    assert_eq!(
        res,
        vec![format!("{seq}/topic_a"), format!("{seq}/topic_b")],
        "$outside [6, 19]: range(a)=5 and range(b)=20 are both outside"
    );

    let res = query_topics_by_aggregator(
        &mut client,
        "mock.value",
        Aggregator::Range,
        filter::outside([4, 10]),
    )
    .await
    .unwrap();
    assert_eq!(
        res,
        vec![format!("{seq}/topic_b")],
        "$outside [4, 10]: only range(b)=20 is outside"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_count_aggregator(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_count";
    // topic_a: 6 valid values
    // topic_b: 3 samples, one null -> 2 valid values
    // topic_c: text field with 4 valid values
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[1, 2, 3, 4, 5, 6])),
            (
                "topic_b",
                nullable_int_batch(20_000, vec![Some(1), None, Some(3)]),
            ),
            ("topic_c", string_batch(30_000, &["a", "b", "c", "d"])),
        ],
    )
    .await;

    let res = query_topics_by_aggregator(
        &mut client,
        "mock.value",
        Aggregator::CountValid,
        filter::eq(6),
    )
    .await
    .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    // nulls are not counted
    let res = query_topics_by_aggregator(
        &mut client,
        "mock.value",
        Aggregator::CountValid,
        filter::lt(3),
    )
    .await
    .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_b")]);

    // text fields are counted from the textual stats
    let res = query_topics_by_aggregator(
        &mut client,
        "mock.name",
        Aggregator::CountValid,
        filter::eq(4),
    )
    .await
    .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_c")]);

    let mut res = query_topics_by_aggregator(
        &mut client,
        "mock.value",
        Aggregator::CountValid,
        filter::is_in([2, 6]),
    )
    .await
    .unwrap();
    res.sort();
    assert_eq!(
        res,
        vec![format!("{seq}/topic_a"), format!("{seq}/topic_b")]
    );

    // the total count includes the nulls: topic_b has 3 samples
    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Count, filter::eq(3))
            .await
            .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_b")]);

    let res =
        query_topics_by_aggregator(&mut client, "mock.name", Aggregator::Count, filter::eq(4))
            .await
            .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_c")]);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_count_aggregator_nan(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_count_nan";
    // topic_a: [1, nan, 3, nan] -> 2 valid values, 4 samples
    // topic_b: [1, null, nan] -> 1 valid value, 3 samples
    setup_topics(
        &mut client,
        seq,
        vec![
            (
                "topic_a",
                nullable_float_batch(
                    10_000,
                    vec![Some(1.0), Some(f64::NAN), Some(3.0), Some(f64::NAN)],
                ),
            ),
            (
                "topic_b",
                nullable_float_batch(20_000, vec![Some(1.0), None, Some(f64::NAN)]),
            ),
        ],
    )
    .await;

    // nan and nulls are not counted as samples
    let res = query_topics_by_aggregator(
        &mut client,
        "mock.value",
        Aggregator::CountValid,
        filter::eq(2),
    )
    .await
    .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    let res = query_topics_by_aggregator(
        &mut client,
        "mock.value",
        Aggregator::CountValid,
        filter::eq(1),
    )
    .await
    .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_b")]);

    // the total count includes nan and nulls
    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Count, filter::eq(4))
            .await
            .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Count, filter::eq(3))
            .await
            .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_b")]);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_aggregator_list_field(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_aggr_list";
    // list_test: 2 rows, elements [1, 2] and [3]
    setup_topics(
        &mut client,
        seq,
        vec![(
            "topic_a",
            int_list_batch(10_000, &[1, 2], &[vec![1, 2], vec![3]]),
        )],
    )
    .await;

    // computed on the elements of the lists
    let res = query_topics_by_aggregator(
        &mut client,
        "mock.list_test",
        Aggregator::Max,
        filter::eq(3),
    )
    .await
    .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    let res = query_topics_by_aggregator(
        &mut client,
        "mock.list_test",
        Aggregator::Min,
        filter::eq(1),
    )
    .await
    .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    // 3 - 1
    let res = query_topics_by_aggregator(
        &mut client,
        "mock.list_test",
        Aggregator::Range,
        filter::eq(2),
    )
    .await
    .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    // computed on the rows
    let res = query_topics_by_aggregator(
        &mut client,
        "mock.list_test",
        Aggregator::Count,
        filter::eq(2),
    )
    .await
    .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    // 2 rows 5 ns apart -> (2 - 1) / 5e-9 = 2e8 Hz
    let res = query_topics_by_aggregator(
        &mut client,
        "mock.list_test",
        Aggregator::Rate,
        filter::between([1.9e8, 2.1e8]),
    )
    .await
    .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    for aggr in [
        Aggregator::CountValid,
        Aggregator::Mean,
        Aggregator::Var,
        Aggregator::Std,
        Aggregator::First,
        Aggregator::Last,
    ] {
        let err = query_topics_by_aggregator(&mut client, "mock.list_test", aggr, filter::gt(0))
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            Code::InvalidArgument,
            "{aggr:?} is not supported on list fields"
        );
    }

    // the scalar fields of the same topic are not affected
    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Mean, filter::eq(1.5))
            .await
            .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_aggregator_list_of_structs(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_aggr_struct_list";
    // readings.x: 3 rows, elements [1, 4], [7] and [2, 3, 9], with y = 10 * x
    setup_topics(
        &mut client,
        seq,
        vec![(
            "topic_a",
            struct_list_batch(
                10_000,
                &[
                    vec![(1.0, 10.0), (4.0, 40.0)],
                    vec![(7.0, 70.0)],
                    vec![(2.0, 20.0), (3.0, 30.0), (9.0, 90.0)],
                ],
            ),
        )],
    )
    .await;
    let topic = vec![format!("{seq}/topic_a")];

    for (aggr, cond) in [
        (Aggregator::Max, filter::eq(9)),
        (Aggregator::Min, filter::eq(1)),
        (Aggregator::Range, filter::eq(8)), // eq = 9 -1
    ] {
        let res = query_topics_by_aggregator(&mut client, "mock.readings.x", aggr, cond)
            .await
            .unwrap();
        assert_eq!(res, topic, "{aggr:?} on the elements");
    }

    // computed on the rows: 3 rows
    let res = query_topics_by_aggregator(
        &mut client,
        "mock.readings.x",
        Aggregator::Count,
        filter::eq(3),
    )
    .await
    .unwrap();
    assert_eq!(res, topic);

    // 3 rows 5 ns apart -> (3 - 1) / 10e-9 = 2e8 Hz
    let res = query_topics_by_aggregator(
        &mut client,
        "mock.readings.x",
        Aggregator::Rate,
        filter::between([1.9e8, 2.1e8]),
    )
    .await
    .unwrap();
    assert_eq!(res, topic);

    let res = query_topics_by_aggregator(
        &mut client,
        "mock.readings.y",
        Aggregator::Max,
        filter::eq(90),
    )
    .await
    .unwrap();
    assert_eq!(res, topic);

    for aggr in [
        Aggregator::CountValid,
        Aggregator::Mean,
        Aggregator::Var,
        Aggregator::Std,
        Aggregator::First,
        Aggregator::Last,
    ] {
        let err = query_topics_by_aggregator(&mut client, "mock.readings.x", aggr, filter::gt(0))
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            Code::InvalidArgument,
            "{aggr:?} is not supported on lists of structs"
        );
    }

    // an index specifier is rejected, even with an aggregator supported on lists
    let err = query_topics_by_aggregator(
        &mut client,
        "mock.readings[?].x",
        Aggregator::Max,
        filter::gt(0),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_aggregator_mean(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_mean";
    // topic_a: [1, 2, 3, 4, 5, 6] -> mean 3.5
    // topic_b: [1, null, 5] -> mean 3 (the valid values are 2)
    // topic_c: text field, the mean is not defined
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[1, 2, 3, 4, 5, 6])),
            (
                "topic_b",
                nullable_int_batch(20_000, vec![Some(1), None, Some(5)]),
            ),
            ("topic_c", string_batch(30_000, &["a", "b"])),
        ],
    )
    .await;

    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Mean, filter::eq(3.5))
            .await
            .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    // nulls are not part of the mean
    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Mean, filter::eq(3))
            .await
            .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_b")]);

    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Mean, filter::gt(3))
            .await
            .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    // the mean is not defined on text
    let err = query_topics_by_aggregator(&mut client, "mock.name", Aggregator::Mean, filter::gt(1))
        .await
        .unwrap_err();
    assert_eq!(
        err.code(),
        Code::InvalidArgument,
        "mean is not defined on text"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_aggregator_var_std(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_var_std";
    // topic_a: [1, 2, 3, 4, 5, 6] -> var 3.5, std ~1.87
    // topic_b: [1, null, 5] -> var 8, std ~2.83 (the valid values are 2)
    // topic_c: text field, var and std are not defined
    // topic_d: [null, null] -> no valid values, var and std are not defined
    // topic_e: [7] -> a single valid value, var and std are not defined
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[1, 2, 3, 4, 5, 6])),
            (
                "topic_b",
                nullable_int_batch(20_000, vec![Some(1), None, Some(5)]),
            ),
            ("topic_c", string_batch(30_000, &["a", "b"])),
            ("topic_d", nullable_int_batch(40_000, vec![None, None])),
            ("topic_e", int_batch(50_000, &[7])),
        ],
    )
    .await;

    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Var, filter::eq(3.5))
            .await
            .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    // nulls are not part of the variance
    let res = query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Var, filter::eq(8))
        .await
        .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_b")]);

    let res = query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Std, filter::lt(2))
        .await
        .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    let res = query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Std, filter::gt(2))
        .await
        .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_b")]);

    // topic_d and topic_e never match, their var and std are NULL
    for aggr in [Aggregator::Var, Aggregator::Std] {
        let mut res = query_topics_by_aggregator(&mut client, "mock.value", aggr, filter::ge(0))
            .await
            .unwrap();
        res.sort();
        assert_eq!(
            res,
            vec![format!("{seq}/topic_a"), format!("{seq}/topic_b")],
            "{aggr:?} is not defined with less than two valid values"
        );
    }

    for aggr in [Aggregator::Var, Aggregator::Std] {
        let err = query_topics_by_aggregator(&mut client, "mock.name", aggr, filter::gt(1))
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            Code::InvalidArgument,
            "{aggr:?} is not defined on text"
        );
    }

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_aggregator_first_last(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_first_last";
    // topic_a: [1, 2, 3, 4, 5, 6] -> first 1, last 6
    // topic_b: [null, 2, 5] -> first null, last 5
    // topic_c: text field ["apple", "kiwi"] -> first "apple", last "kiwi"
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[1, 2, 3, 4, 5, 6])),
            (
                "topic_b",
                nullable_int_batch(20_000, vec![None, Some(2), Some(5)]),
            ),
            ("topic_c", string_batch(30_000, &["apple", "kiwi"])),
        ],
    )
    .await;

    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::First, filter::eq(1))
            .await
            .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    // the first value of topic_b is null, so it never matches
    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::First, filter::ge(0))
            .await
            .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    let mut res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Last, filter::ge(5))
            .await
            .unwrap();
    res.sort();
    assert_eq!(
        res,
        vec![format!("{seq}/topic_a"), format!("{seq}/topic_b")]
    );

    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Last, filter::lt(6.0))
            .await
            .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_b")]);

    // text fields
    let res = query_topics_by_aggregator(
        &mut client,
        "mock.name",
        Aggregator::First,
        filter::eq("apple"),
    )
    .await
    .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_c")]);

    let res = query_topics_by_aggregator(
        &mut client,
        "mock.name",
        Aggregator::Last,
        filter::matches("ki*"),
    )
    .await
    .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_c")]);

    let res = query_topics_by_aggregator(
        &mut client,
        "mock.name",
        Aggregator::Last,
        filter::matches("ap*"),
    )
    .await
    .unwrap();
    assert!(res.is_empty(), "the last value of topic_c is \"kiwi\"");

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_aggregator_rate(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_rate";
    // topic_a: 6 samples 5 ns apart -> (6 - 1) / 25e-9 = 2e8 Hz
    // topic_b: 3 samples 10 ns apart, two null -> (3 - 1) / 20e-9 = 1e8 Hz
    // topic_c: a single sample -> rate is not defined
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[1, 2, 3, 4, 5, 6])),
            (
                "topic_b",
                nullable_int_batch_at(vec![20_000, 20_010, 20_020], vec![None, Some(2), None]),
            ),
            ("topic_c", int_batch(30_000, &[7])),
        ],
    )
    .await;

    let res = query_topics_by_aggregator(
        &mut client,
        "mock.value",
        Aggregator::Rate,
        filter::gt(1.5e8),
    )
    .await
    .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    let res = query_topics_by_aggregator(
        &mut client,
        "mock.value",
        Aggregator::Rate,
        filter::between([0.9e8, 1.1e8]),
    )
    .await
    .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_b")]);

    // topic_c never matches, its rate is NULL
    let mut res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Rate, filter::ge(0))
            .await
            .unwrap();
    res.sort();
    assert_eq!(
        res,
        vec![format!("{seq}/topic_a"), format!("{seq}/topic_b")]
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_aggregator_multiple_chunks(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_multi_chunk";
    let topic_name = format!("{seq}/topic_a");
    actions::sequence_create(&mut client, seq, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, seq).await.unwrap();
    let uuid = actions::topic_create(&mut client, &session_uuid, &topic_name, "")
        .await
        .unwrap();
    // one chunk per batch: [1, 2, 3] and [4, 5, 6]
    actions::do_put(
        &mut client,
        &uuid,
        &topic_name,
        vec![int_batch(10_000, &[1, 2, 3]), int_batch(20_000, &[4, 5, 6])],
        false,
    )
    .await
    .unwrap();
    actions::session_finalize(&mut client, &session_uuid)
        .await
        .unwrap();

    // the aggregators are computed over the whole topic
    let matching = [
        (Aggregator::Max, filter::eq(6)),
        (Aggregator::Min, filter::eq(1)),
        (Aggregator::Range, filter::eq(5)),
        (Aggregator::CountValid, filter::eq(6)),
        (Aggregator::Count, filter::eq(6)),
        (Aggregator::Mean, filter::eq(3.5)),
        (Aggregator::Var, filter::eq(3.5)),
        (Aggregator::First, filter::eq(1)),
        (Aggregator::Last, filter::eq(6)),
        (Aggregator::Rate, filter::between([4.99e5, 5.0e5])),
    ];
    for (aggr, cond) in matching {
        let res = query_topics_by_aggregator(&mut client, "mock.value", aggr, cond)
            .await
            .unwrap();
        assert_eq!(res, vec![topic_name.clone()], "{aggr:?} over two chunks");
    }

    // the values of a single chunk never match
    let single_chunk = [
        (Aggregator::Max, filter::eq(3)),
        (Aggregator::Min, filter::eq(4)),
        (Aggregator::Range, filter::eq(2)),
        (Aggregator::Count, filter::eq(3)),
        (Aggregator::Mean, filter::eq(2)),
        (Aggregator::First, filter::eq(4)),
        (Aggregator::Last, filter::eq(3)),
    ];
    for (aggr, cond) in single_chunk {
        let res = query_topics_by_aggregator(&mut client, "mock.value", aggr, cond)
            .await
            .unwrap();
        assert!(res.is_empty(), "{aggr:?} must not use a single chunk");
    }

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_aggregator_mean_multiple_chunks(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_mean_multi_chunk";
    // topic_a: [1] and [4, 4, 4] -> weighted mean 13 / 4 = 3.25 (the mean of the chunk means is 2.5)
    // topic_b: [null, nan] and [2, 4] -> 3, the chunk without valid values is skipped
    // topic_c: [1, 2] and [inf] -> NULL, the moments of the second chunk are not finite
    // topic_d: [null] and [nan] -> NULL, no valid values at all
    let topics = [
        (
            "topic_a",
            vec![int_batch(10_000, &[1]), int_batch(20_000, &[4, 4, 4])],
        ),
        (
            "topic_b",
            vec![
                nullable_float_batch(10_000, vec![None, Some(f64::NAN)]),
                nullable_float_batch(20_000, vec![Some(2.0), Some(4.0)]),
            ],
        ),
        (
            "topic_c",
            vec![
                nullable_float_batch(10_000, vec![Some(1.0), Some(2.0)]),
                nullable_float_batch(20_000, vec![Some(f64::INFINITY)]),
            ],
        ),
        (
            "topic_d",
            vec![
                nullable_float_batch(10_000, vec![None]),
                nullable_float_batch(20_000, vec![Some(f64::NAN)]),
            ],
        ),
    ];
    actions::sequence_create(&mut client, seq, "")
        .await
        .unwrap();
    let (_, session_uuid) = actions::session_create(&mut client, seq).await.unwrap();
    for (suffix, batches) in topics {
        let topic_name = format!("{seq}/{suffix}");
        let uuid = actions::topic_create(&mut client, &session_uuid, &topic_name, "")
            .await
            .unwrap();
        actions::do_put(&mut client, &uuid, &topic_name, batches, false)
            .await
            .unwrap();
    }
    actions::session_finalize(&mut client, &session_uuid)
        .await
        .unwrap();

    // the chunk means are weighted by their valid values
    let res = query_topics_by_aggregator(
        &mut client,
        "mock.value",
        Aggregator::Mean,
        filter::eq(3.25),
    )
    .await
    .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_a")]);

    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Mean, filter::eq(2.5))
            .await
            .unwrap();
    assert!(res.is_empty(), "the chunk means must not be averaged");

    let res =
        query_topics_by_aggregator(&mut client, "mock.value", Aggregator::Mean, filter::eq(3))
            .await
            .unwrap();
    assert_eq!(res, vec![format!("{seq}/topic_b")]);

    // topic_c and topic_d never match, their mean is NULL
    let mut res = query_topics_by_aggregator(
        &mut client,
        "mock.value",
        Aggregator::Mean,
        filter::gt(f64::MIN),
    )
    .await
    .unwrap();
    res.sort();
    assert_eq!(
        res,
        vec![format!("{seq}/topic_a"), format!("{seq}/topic_b")]
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_aggregator_rejects_unsupported_predicates(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_aggr_invalid";
    setup_topics(
        &mut client,
        seq,
        vec![(
            "topic_a",
            int_list_batch(10_000, &[1, 2], &[vec![1, 2], vec![3]]),
        )],
    )
    .await;

    for field in [
        "mock.list_test[?]",
        "mock.list_test[!]",
        "mock.list_test[0]",
    ] {
        let err = query_topics_by_aggregator(&mut client, field, Aggregator::Max, filter::gt(1))
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            Code::InvalidArgument,
            "aggregators are not supported on list field `{field}`"
        );
    }

    // An aggregate can't be compared with an array operand
    let err = query_topics_by_aggregator(
        &mut client,
        "mock.value",
        Aggregator::Max,
        filter::eq(vec![1_i64, 2]),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.code(),
        Code::InvalidArgument,
        "aggregators are not supported with array operands"
    );

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_bool_aggregator_is_rejected(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_bool_aggr";
    setup_topics(
        &mut client,
        seq,
        vec![("topic_a", bool_batch(10_000, &[true, false]))],
    )
    .await;

    for aggr in [
        proto_query::Aggregator::Max,
        proto_query::Aggregator::Min,
        proto_query::Aggregator::Range,
    ] {
        let ontology = proto_query::OntologyFilter {
            predicates: vec![proto_query::OntologyPredicate {
                field: "mock.flag".to_owned(),
                aggregator: Some(aggr as i32),
                condition: Some(filter::eq(true)),
            }],
        };

        let err = actions::query(
            &mut client,
            proto_query::Filter {
                ontology: Some(ontology),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(
            err.code(),
            Code::InvalidArgument,
            "{aggr:?} is not supported on booleans"
        );
    }

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_aggregated_and_regular_predicates(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_aggr_mixed";
    // topic_a: [1, 2, 3, 4, 5, 6] (min=1, max=6)
    // topic_b: [10, 20, 30] (min=10, max=30)
    // topic_c: [2, 50] (min=2, max=50)
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[1, 2, 3, 4, 5, 6])),
            ("topic_b", int_batch(20_000, &[10, 20, 30])),
            ("topic_c", int_batch(30_000, &[2, 50])),
        ],
    )
    .await;

    // Each predicate is a (aggregator, condition) pair on `mock.value`,
    // a `None` aggregator makes it a regular predicate
    macro_rules! query_locs {
        ($client:expr, [$(($aggr:expr, $cond:expr)),+ $(,)?]) => {{
            let ontology = proto_query::OntologyFilter {
                predicates: vec![$(proto_query::OntologyPredicate {
                    field: "mock.value".to_owned(),
                    aggregator: {
                        let aggr: Option<proto_query::Aggregator> = $aggr;
                        aggr.map(|a| a as i32)
                    },
                    condition: Some($cond),
                }),+],
            };

            let mut locs = actions::query(
                $client,
                proto_query::Filter {
                    ontology: Some(ontology),
                    ..Default::default()
                },
            )
            .await
            .map(|items| topic_locators(&items))
            .unwrap();
            locs.sort();
            locs
        }};
    }

    // Regular and aggregated predicates on the same field
    let locs = query_locs!(
        &mut client,
        [
            (None, filter::gt(5)),
            (Some(Aggregator::Max), filter::lt(40)),
        ]
    );
    assert_eq!(
        locs,
        vec![format!("{seq}/topic_a"), format!("{seq}/topic_b")],
        "some sample > 5 and max < 40: max(c)=50 is excluded"
    );

    let locs = query_locs!(
        &mut client,
        [
            (None, filter::gt(25)),
            (Some(Aggregator::Max), filter::lt(40)),
        ]
    );
    assert_eq!(
        locs,
        vec![format!("{seq}/topic_b")],
        "some sample > 25 and max < 40: no sample of a is > 25, max(c)=50"
    );

    // Several aggregated predicates
    let locs = query_locs!(
        &mut client,
        [
            (Some(Aggregator::Min), filter::gt(1)),
            (Some(Aggregator::Max), filter::lt(40)),
        ]
    );
    assert_eq!(
        locs,
        vec![format!("{seq}/topic_b")],
        "min > 1 and max < 40: min(a)=1, max(c)=50"
    );

    // No topic satisfies the aggregated predicates
    let locs = query_locs!(
        &mut client,
        [
            (None, filter::gt(0)),
            (Some(Aggregator::Max), filter::gt(100)),
        ]
    );
    assert!(locs.is_empty(), "no max is > 100, got: {locs:?}");

    server.shutdown().await;
}

#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_aggregator_rejected_by_clusterize(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_aggr_clusterize";
    setup_topics(
        &mut client,
        seq,
        vec![("topic_a", int_batch(10_000, &[1, 2, 3]))],
    )
    .await;

    let aggregated = proto_query::OntologyPredicate {
        field: "mock.value".to_owned(),
        aggregator: Some(proto_query::Aggregator::Max as i32),
        condition: Some(filter::gt(1)),
    };
    let regular = proto_query::OntologyPredicate {
        field: "mock.value".to_owned(),
        aggregator: None,
        condition: Some(filter::gt(1)),
    };

    for predicates in [
        vec![aggregated.clone()],
        vec![regular.clone(), aggregated.clone()],
    ] {
        let err = actions::topic_filter_clusterize(
            &mut client,
            &format!("{seq}/topic_a"),
            50,
            proto_query::OntologyFilter { predicates },
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
    }

    // Same check on every topic of intersect
    let params = |predicates| mosaicod_marshal::requests::TopicClusterizeParams {
        locator: format!("{seq}/topic_a"),
        clustering_dt_ns: 50,
        ontology: Some(proto_query::OntologyFilter { predicates }),
        timestamp_range: None,
    };
    let err = actions::topic_filter_intersect(
        &mut client,
        vec![params(vec![regular]), params(vec![aggregated])],
        0,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    server.shutdown().await;
}

/// A topic or sequence filter matching no topic restricts the ontology search to no
/// topic, with regular and with aggregated predicates.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_empty_topic_filter_matches_nothing(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_empty_topic_filter";
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_a", int_batch(10_000, &[1, 2, 3])),
            ("topic_b", int_batch(20_000, &[1, 2, 3])),
        ],
    )
    .await;

    let topic_filter = |name: &str| proto_query::Filter {
        topic: Some(proto_query::TopicFilter {
            name: Some(filter::eq(name)),
            ..Default::default()
        }),
        ..Default::default()
    };
    let sequence_filter = |name: &str| proto_query::Filter {
        sequence: Some(proto_query::SequenceFilter {
            name: Some(filter::eq(name)),
            ..Default::default()
        }),
        ..Default::default()
    };
    let all = vec![format!("{seq}/topic_a"), format!("{seq}/topic_b")];

    // (filter, expected topics): a filter matching no topic, and one matching all
    // of them to check that the ontology predicates are still applied
    let cases = [
        ("topic /missing", topic_filter("/missing"), vec![]),
        ("sequence missing", sequence_filter("missing"), vec![]),
        ("sequence", sequence_filter(seq), all),
    ];

    for (label, base, expected) in cases {
        for (aggr, cond) in [
            (None, filter::ge(2)),
            (Some(Aggregator::Max), filter::eq(3)),
            (Some(Aggregator::Count), filter::eq(3)),
        ] {
            let query = proto_query::Filter {
                ontology: Some(proto_query::OntologyFilter {
                    predicates: vec![proto_query::OntologyPredicate {
                        field: "mock.value".to_owned(),
                        aggregator: aggr.map(|a| a as i32),
                        condition: Some(cond),
                    }],
                }),
                ..base.clone()
            };
            let mut locs = topic_locators(&actions::query(&mut client, query).await.unwrap());
            locs.sort();
            assert_eq!(locs, expected, "{label} ({aggr:?})");
        }
    }

    server.shutdown().await;
}

/// When the chunk stats prove that a topic matches, the topic is returned without
/// reading its data: the queries below still return it after its data files are deleted.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_proven_match_skips_scan(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let seq = "seq_proven_match";
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_int", int_batch(10_000, &[1, 2, 3])),
            ("topic_text", string_batch(20_000, &["apple", "pear"])),
            ("topic_bool", bool_batch(30_000, &[true, false])),
        ],
    )
    .await;

    let data_files = server.store.list("", Some("parquet")).await.unwrap();
    assert!(!data_files.is_empty());
    for file in data_files {
        server.store.delete(file).await.unwrap();
    }

    // (label, filter, proven topic): the min or max of the chunk satisfies the predicate,
    // or one predicate holds on every row and the other on the min or max
    let cases = [
        (
            "eq min",
            filter::ontology_filter([("mock.value", filter::eq(1))]),
            "topic_int",
        ),
        (
            "ne",
            filter::ontology_filter([("mock.value", filter::ne(5))]),
            "topic_int",
        ),
        (
            "lt",
            filter::ontology_filter([("mock.value", filter::lt(2))]),
            "topic_int",
        ),
        (
            "le",
            filter::ontology_filter([("mock.value", filter::le(1))]),
            "topic_int",
        ),
        (
            "gt",
            filter::ontology_filter([("mock.value", filter::gt(2))]),
            "topic_int",
        ),
        (
            "ge",
            filter::ontology_filter([("mock.value", filter::ge(3))]),
            "topic_int",
        ),
        (
            "between",
            filter::ontology_filter([("mock.value", filter::between([1, 2]))]),
            "topic_int",
        ),
        (
            "outside",
            filter::ontology_filter([("mock.value", filter::outside([2, 5]))]),
            "topic_int",
        ),
        (
            "in",
            filter::ontology_filter([("mock.value", filter::is_in([1, 7]))]),
            "topic_int",
        ),
        (
            "two predicates",
            filter::ontology_filter([("mock.value", filter::ge(2)), ("mock.value", filter::le(3))]),
            "topic_int",
        ),
        (
            "text eq max",
            filter::ontology_filter([("mock.name", filter::eq("pear"))]),
            "topic_text",
        ),
        (
            "bool eq",
            filter::ontology_filter([("mock.flag", filter::eq(true))]),
            "topic_bool",
        ),
    ];

    for (label, ontology, expected) in cases {
        let items = actions::query(
            &mut client,
            proto_query::Filter {
                ontology: Some(ontology),
                ..Default::default()
            },
        )
        .await
        .unwrap_or_else(|e| panic!("{label}: {e}"));
        assert_eq!(
            topic_locators(&items),
            vec![format!("{seq}/{expected}")],
            "{label}"
        );
    }

    // 2 is neither the min nor the max of topic_int: the topic must be read, and its data is gone
    let res = actions::query(
        &mut client,
        proto_query::Filter {
            ontology: Some(filter::ontology_filter([("mock.value", filter::eq(2))])),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(res.unwrap_err().code(), Code::Internal);

    server.shutdown().await;
}

/// A topic matches several predicates only when one row satisfies all of them, even if
/// each predicate alone is satisfied by some row of the chunk.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_predicates_match_on_the_same_row(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    let ints = |values: &[i64]| Arc::new(Int64Array::from(values.to_vec())) as ArrayRef;

    let seq = "seq_same_row";
    setup_topics(
        &mut client,
        seq,
        vec![
            ("topic_gap", int_batch(10_000, &[1, 5])),
            ("topic_mid", int_batch(20_000, &[1, 3, 5])),
            ("topic_inner", int_batch(30_000, &[2, 3, 4])),
            // (a, b) rows: (1, 5), (5, 1)
            (
                "pair_crossed",
                two_column_batch(40_000, ints(&[1, 5]), ints(&[5, 1])),
            ),
            // (a, b) rows: (5, 1), (5, 5)
            (
                "pair_aligned",
                two_column_batch(50_000, ints(&[5, 5]), ints(&[1, 5])),
            ),
        ],
    )
    .await;

    let cases = [
        (
            "value in [2, 4]",
            filter::ontology_filter([("mock.value", filter::ge(2)), ("mock.value", filter::le(4))]),
            vec!["topic_inner", "topic_mid"],
        ),
        (
            "a >= 5 and b >= 5",
            filter::ontology_filter([("mock.a", filter::ge(5)), ("mock.b", filter::ge(5))]),
            vec!["pair_aligned"],
        ),
        (
            "a == 5 and b between [4, 6]",
            filter::ontology_filter([
                ("mock.a", filter::eq(5)),
                ("mock.b", filter::between([4, 6])),
            ]),
            vec!["pair_aligned"],
        ),
        (
            "b between [4, 6] and a == 5",
            filter::ontology_filter([
                ("mock.b", filter::between([4, 6])),
                ("mock.a", filter::eq(5)),
            ]),
            vec!["pair_aligned"],
        ),
    ];

    for (label, ontology, expected) in cases {
        let items = actions::query(
            &mut client,
            proto_query::Filter {
                ontology: Some(ontology),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let mut locators = topic_locators(&items);
        locators.sort();
        let expected: Vec<String> = expected.iter().map(|t| format!("{seq}/{t}")).collect();
        assert_eq!(locators, expected, "{label}");
    }

    server.shutdown().await;
}

/// Null and NaN values never satisfy a comparison, so the chunk stats do not count them
/// as matching rows.
#[sqlx::test(migrator = "mosaicod_db::testing::MIGRATOR")]
async fn test_ontology_nulls_and_nan_do_not_match(pool: db::testing::Pool) {
    let server = common::ServerBuilder::new(common::HOST, pool).build().await;
    let mut client = common::ClientBuilder::new(common::HOST, server.port())
        .build()
        .await;

    // In every topic only the row with b = 5 satisfies b >= 3
    let b = || Arc::new(Int64Array::from(vec![5, 1])) as ArrayRef;
    let ints = |values: Vec<Option<i64>>| Arc::new(Int64Array::from(values)) as ArrayRef;
    let texts = |values: Vec<Option<&str>>| Arc::new(StringArray::from(values)) as ArrayRef;

    let seq = "seq_proof_nulls";
    setup_topics(
        &mut client,
        seq,
        vec![
            (
                "int_null",
                two_column_batch(10_000, ints(vec![None, Some(1)]), b()),
            ),
            (
                "int_valid",
                two_column_batch(20_000, ints(vec![Some(1), Some(1)]), b()),
            ),
            (
                "int_all_null",
                two_column_batch(30_000, ints(vec![None, None]), b()),
            ),
            // The NaN row is the only one with b = 5
            (
                "float_nan",
                two_column_batch(
                    40_000,
                    Arc::new(Float64Array::from(vec![1.0, f64::NAN, 2.0])),
                    Arc::new(Int64Array::from(vec![1, 5, 1])),
                ),
            ),
            (
                "text_null",
                two_column_batch(50_000, texts(vec![None, Some("x")]), b()),
            ),
            (
                "text_valid",
                two_column_batch(60_000, texts(vec![Some("x"), Some("x")]), b()),
            ),
            (
                "text_all_null",
                two_column_batch(70_000, texts(vec![None, None]), b()),
            ),
        ],
    )
    .await;

    let cases = [
        (
            "a <= 2.5 and b >= 3",
            filter::ontology_filter([("mock.a", filter::le(2.5)), ("mock.b", filter::ge(3))]),
            vec!["int_valid"],
        ),
        (
            "a == x and b >= 3",
            filter::ontology_filter([("mock.a", filter::eq("x")), ("mock.b", filter::ge(3))]),
            vec!["text_valid"],
        ),
        // NaN differs from 1, a null is neither equal nor different
        (
            "a != 1",
            filter::ontology_filter([("mock.a", filter::ne(1))]),
            vec!["float_nan"],
        ),
        (
            "a != y",
            filter::ontology_filter([("mock.a", filter::ne("y"))]),
            vec!["text_null", "text_valid"],
        ),
    ];

    for (label, ontology, expected) in cases {
        let items = actions::query(
            &mut client,
            proto_query::Filter {
                ontology: Some(ontology),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let mut locators = topic_locators(&items);
        locators.sort();
        let expected: Vec<String> = expected.iter().map(|t| format!("{seq}/{t}")).collect();
        assert_eq!(locators, expected, "{label}");
    }

    server.shutdown().await;
}
