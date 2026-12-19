#[path = "../tests/stand_ins/mod.rs"]
mod stand_ins;

use std::fmt::Write;

use arrow_ipc::writer::StreamWriter;
use mosaico_core::{ConnectOptions, Encode, MosaicoClient, SessionLevelErrorPolicy, record_schema};
use mosaico_ontology::{
    BatteryState, CameraInfo, FrameTransform, MotionState, RobotJoint, StringData,
};

fn schema_line<T: Encode>() -> String {
    let schema = record_schema::<T>();
    let bytes = StreamWriter::try_new(Vec::new(), &schema)
        .and_then(StreamWriter::into_inner)
        .unwrap();
    let hexed = bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    });
    format!("{} {hexed}", T::TAG)
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [mode] if mode == "schemas" => {
            for line in [
                schema_line::<CameraInfo>(),
                schema_line::<FrameTransform>(),
                schema_line::<RobotJoint>(),
                schema_line::<MotionState>(),
                schema_line::<BatteryState>(),
                schema_line::<StringData>(),
            ] {
                println!("{line}");
            }
        }
        [mode, sequence] if mode == "write" => {
            let port = std::env::var("MOSAICO_PORT")
                .expect("MOSAICO_PORT is not set")
                .parse()
                .expect("MOSAICO_PORT is not a port number");
            let client = MosaicoClient::connect(ConnectOptions::new("localhost", port))
                .await
                .unwrap();
            let mut writer = client
                .sequence_create(sequence, None, SessionLevelErrorPolicy::Delete)
                .await
                .unwrap();
            stand_ins::write_all(&mut writer).await;
            writer.finish().await.unwrap();
        }
        _ => {
            eprintln!("usage: stand_ins schemas | stand_ins write <sequence>");
            std::process::exit(2);
        }
    }
}
