use std::error::Error;
use std::process::ExitCode;
use std::time::SystemTime;

use mosaico_core::{
    ConnectOptions, MosaicoClient, SessionLevelErrorPolicy, Timestamp, TopicLevelErrorPolicy,
    UserMetadata,
};
use mosaico_ontology::{Imu, Vector3d};

const SAMPLES: i32 = 1_000;
const PERIOD_NS: i32 = 10_000_000;

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Box<dyn Error>> {
    let sequence_name = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "rust_example".to_owned());
    let client = MosaicoClient::connect(ConnectOptions::from_env("localhost", 6726)?).await?;

    let metadata = UserMetadata::from_json(r#"{"robot": "demo"}"#)?;
    let start = Timestamp::try_from(SystemTime::now())?.as_ns();
    let mut writer = client
        .sequence_create(
            &sequence_name,
            Some(&metadata),
            SessionLevelErrorPolicy::Delete,
        )
        .await?;
    let result = async {
        let imu = writer
            .topic_create_for::<Imu>("/imu", None, TopicLevelErrorPolicy::Raise)
            .await?;
        for i in 0..SAMPLES {
            let elapsed_ns = i64::from(i) * i64::from(PERIOD_NS);
            let seconds = f64::from(i) * f64::from(PERIOD_NS) / 1e9;
            let sample = Imu {
                header: None,
                acceleration: Vector3d::new(0.0, 0.0, 9.81 + (2.0 * seconds).sin()),
                angular_velocity: Vector3d::new(0.0, 0.0, 0.1),
                orientation: None,
            };
            imu.push(start + elapsed_ns, &sample).await?;
        }
        Ok(())
    }
    .await;
    writer.complete(result).await?;

    println!("wrote {SAMPLES} IMU samples to the sequence {sequence_name}");
    client.close();
    Ok(())
}
