//! Typed robotics data for Mosaico: IMU samples, images, poses and the other standard types.
//!
//! The types a topic can hold are [`Imu`], [`Image`], [`CompressedImage`], [`CameraInfo`],
//! [`FrameTransform`], [`RobotJoint`], [`MotionState`], [`BatteryState`] and [`StringData`]. Each
//! implements the `mosaico-core` traits [`Decode`](mosaico_core::Decode), to read messages, and
//! [`Encode`](mosaico_core::Encode), to write them. Its tag
//! ([`Ontology::TAG`](mosaico_core::Ontology::TAG)), such as `IMU` for [`Imu`], is stored with
//! every topic of that type, and a typed read checks it: a topic is read only as the type whose
//! tag matches its own exactly. The other types, such as [`Vector3d`] or [`Header`], are the
//! fields of these.
//!
//! Topics of other types can still be read as Arrow record batches, with
//! [`TopicHandler::get_batch_streamer`](mosaico_core::TopicHandler::get_batch_streamer).
//!
//! Most types come in two forms:
//!
//! - The **model**, such as [`Imu`], is an owned struct with public fields. It is what
//!   [`TopicDataWriter::push`](mosaico_core::TopicDataWriter::push) writes.
//! - The **view**, such as [`ImuView`], reads one row of a record batch in place, without
//!   copying it. It is the `data` of every [`Message`](mosaico_core::Message) a typed read
//!   yields. Its fields are methods that return a [`Result`](mosaico_core::Result), since a
//!   required field can be null in the stored data. `to_model()` makes an owned copy.
//!
//! The types a topic can hold also have a record builder, such as [`ImuBuilder`], which appends
//! models to Arrow columns when they are pushed. Programs rarely use it directly.
//!
//! # Example
//!
//! This example writes IMU samples to a new sequence, reads them back and searches for the
//! sequences with a strong vertical acceleration. The writes run in an async block whose result
//! goes to [`SequenceWriter::complete`](mosaico_core::SequenceWriter::complete): it finalizes
//! the session if the block succeeded, and applies the session's error policy otherwise, which
//! here deletes the new sequence.
//!
//! ```no_run
//! use mosaico_core::{
//!     ConnectOptions, MosaicoClient, Query, QueryOntologyCatalog, QueryableField,
//!     SessionLevelErrorPolicy, TopicLevelErrorPolicy,
//! };
//! use mosaico_ontology::{Imu, Vector3d};
//!
//! # async fn example() -> mosaico_core::Result<()> {
//! let client = MosaicoClient::connect(ConnectOptions::new("localhost", 6726)).await?;
//!
//! let mut writer = client
//!     .sequence_create("test_drive", None, SessionLevelErrorPolicy::Delete)
//!     .await?;
//! let result = async {
//!     let topic = writer
//!         .topic_create_for::<Imu>("/imu", None, TopicLevelErrorPolicy::Raise)
//!         .await?;
//!     for i in 0..100 {
//!         let sample = Imu {
//!             header: None,
//!             acceleration: Vector3d::new(0.0, 0.0, 9.81),
//!             angular_velocity: Vector3d::new(0.0, 0.0, 0.1),
//!             orientation: None,
//!         };
//!         topic.push(1_700_000_000_000_000_000 + i * 10_000_000, &sample).await?;
//!     }
//!     Ok(())
//! }
//! .await;
//! writer.complete(result).await?;
//!
//! let sequence = client.sequence_handler("test_drive").await?;
//! let imu = sequence.topic_handler("/imu")?;
//! let mut streamer = imu.get_data_streamer::<Imu>(..).await?;
//! while let Some(msg) = streamer.next().await? {
//!     let z = msg.data.acceleration()?.z()?;
//!     println!("{}: {z}", msg.timestamp_ns.as_ns());
//! }
//!
//! let query = Query::new().append(
//!     QueryOntologyCatalog::new()
//!         .with_expression(QueryableField::new("IMU.acceleration.z").gt(15.0)),
//! );
//! for item in &client.query(&query).await? {
//!     for topic in item.topics() {
//!         println!("{} {}", item.sequence_name(), topic.name());
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Features
//!
//! - `png`: PNG encoding and decoding of [`Image`] pixels. `encode_png` and `decode_png` handle
//!   one image on the calling thread; their batch and column variants handle many images in
//!   parallel. The feature also adds the `Pixels` buffer type and the
//!   `Image::from_linear_pixels` and `Image::to_linear_pixels` methods.

#![warn(missing_docs)]
#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        reason = "the tests build sample values from small loop counters"
    )
)]

mod ext;
mod types;

pub use bytes::Bytes;
#[cfg(feature = "png")]
pub use ext::png::{
    Pixels, decode_png, decode_png_batch, decode_png_batches, decode_png_column, encode_png,
    encode_png_batch, encode_png_column,
};
pub use types::data::base_types::{StringData, StringDataBuilder, StringDataView};
pub use types::data::geometry::{
    Point3d, Point3dView, Pose, PoseView, Quaternion, QuaternionView, Transform, TransformView,
    Vector2d, Vector2dView, Vector3d, Vector3dView,
};
pub use types::data::header::{Header, HeaderView};
pub use types::data::kinematics::{
    Acceleration, AccelerationView, MotionState, MotionStateBuilder, MotionStateView, Velocity,
    VelocityView,
};
pub use types::data::roi::{Roi, RoiView};
pub use types::data::time::{Time, TimeView};
pub use types::sensors::battery_state::{BatteryState, BatteryStateBuilder, BatteryStateView};
pub use types::sensors::camera::{CameraInfo, CameraInfoBuilder, CameraInfoView};
pub use types::sensors::frame_transform::{
    FrameTransform, FrameTransformBuilder, FrameTransformView,
};
pub use types::sensors::image::{
    CompressedImage, CompressedImageBuilder, CompressedImageView, Image, ImageBuilder, ImageFormat,
    ImageView,
};
pub use types::sensors::imu::{Imu, ImuBuilder, ImuView};
pub use types::sensors::robot::{RobotJoint, RobotJointBuilder, RobotJointView};
