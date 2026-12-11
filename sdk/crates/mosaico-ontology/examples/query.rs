use std::error::Error;
use std::process::ExitCode;

use mosaico_core::{
    Condition, ConnectOptions, MosaicoClient, Query, QueryOntologyCatalog, QuerySequence,
    QueryableField,
};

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
    let client = MosaicoClient::connect(ConnectOptions::from_env("localhost", 6726)?).await?;

    let query = Query::new()
        .append(QuerySequence::new().with_user_metadata("robot", Condition::eq("demo")))
        .append(
            QueryOntologyCatalog::new()
                .with_expression(QueryableField::new("IMU.acceleration.z").gt(10.5)),
        );
    let response = client.query(&query).await?;

    for item in &response {
        for topic in item.topics() {
            println!("{} {}", item.sequence_name(), topic.name());
        }
    }
    if response.is_empty() {
        println!("no sequence matches the query");
    }

    client.close();
    Ok(())
}
