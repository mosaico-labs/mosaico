#![allow(
    clippy::cast_possible_wrap,
    reason = "the tests build sample values from small loop counters"
)]

mod stand_ins;

use std::fmt::Debug;
use std::time::{SystemTime, UNIX_EPOCH};

use mosaico_core::{ConnectOptions, Decode, ErrorKind, MosaicoClient, SessionLevelErrorPolicy};
use mosaico_ontology::{Imu, MotionState, Velocity};
use stand_ins::{ROWS, T0, battery, camera, frames, joint, motion, text, write_all};

async fn client() -> MosaicoClient {
    let port = std::env::var("MOSAICO_PORT")
        .expect("MOSAICO_PORT is not set: e2e tests need mosaicod")
        .parse()
        .expect("MOSAICO_PORT is not a port number");
    MosaicoClient::connect(ConnectOptions::new("localhost", port))
        .await
        .expect("mosaicod reachable on MOSAICO_PORT")
}

async fn check<T: Decode + PartialEq + Debug>(
    client: &MosaicoClient,
    name: &str,
    make: fn(usize) -> T,
) {
    let seq = client.sequence_handler(name).await.unwrap();
    let topic = seq.topic_handler(&format!("/{}", T::TAG)).unwrap();
    assert_eq!(topic.ontology_tag(), T::TAG);
    let mut stream = topic.get_data_streamer::<T>(..).await.unwrap();
    let mut rows = 0;
    while let Some(msg) = stream.next().await.unwrap() {
        assert_eq!(msg.timestamp_ns.as_ns(), T0 + rows as i64);
        assert_eq!(msg.to_model().unwrap(), make(rows), "{} row {rows}", T::TAG);
        rows += 1;
    }
    assert_eq!(rows, ROWS);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs mosaicod on MOSAICO_PORT"]
async fn typed_push_read() {
    let client = client().await;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("rust_e2e_types_{nanos}");
    let mut writer = client
        .sequence_create(&name, None, SessionLevelErrorPolicy::Delete)
        .await
        .unwrap();
    write_all(&mut writer).await;
    let still = MotionState {
        velocity: Velocity {
            linear: None,
            angular: None,
            covariance: None,
            covariance_type: None,
            header: None,
        },
        ..motion(1)
    };
    let topic = writer.topic_writer("/MotionState").unwrap();
    let wrong = topic.typed::<Imu>().unwrap_err();
    assert_eq!(wrong.kind(), ErrorKind::InvalidArgument);
    let states = topic.typed::<MotionState>().unwrap();
    let refused = states.push(T0 + ROWS as i64, &still).await.unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::InvalidArgument);
    assert!(
        refused.to_string().contains("'linear' or 'angular'"),
        "{refused}"
    );
    writer.finish().await.unwrap();

    check(&client, &name, camera).await;
    check(&client, &name, frames).await;
    check(&client, &name, joint).await;
    check(&client, &name, motion).await;
    check(&client, &name, battery).await;
    check(&client, &name, text).await;
    client.sequence_delete(&name).await.unwrap();
}
