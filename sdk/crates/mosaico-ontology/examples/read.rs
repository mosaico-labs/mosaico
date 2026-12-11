use std::error::Error;
use std::process::ExitCode;

use mosaico_core::{ConnectOptions, MosaicoClient};
use mosaico_ontology::Imu;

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

    let sequence = client.sequence_handler(&sequence_name).await?;
    let topic = sequence.topic_handler("/imu")?;
    let count = topic.msg_count();
    match (topic.timestamp_ns_min(), topic.timestamp_ns_max()) {
        (Some(min), Some(max)) => println!("{count} messages, from {min} to {max} ns"),
        _ => println!("{count} messages"),
    }

    let mut messages = topic.get_data_streamer::<Imu>(..).await?;
    let mut peak = f64::NEG_INFINITY;
    while let Some(msg) = messages.next().await? {
        peak = peak.max(msg.data.acceleration()?.z()?);
    }
    println!("peak vertical acceleration: {peak:.3} m/s²");

    let mut batches = topic.get_batch_streamer(..).await?;
    let mut rows = 0;
    while let Some(batch) = batches.next_batch().await? {
        rows += batch.num_rows();
    }
    println!("{rows} rows read as Arrow record batches");

    client.close();
    Ok(())
}
