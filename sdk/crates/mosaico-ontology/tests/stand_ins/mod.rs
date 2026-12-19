#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
    reason = "the tests build sample values from small loop counters"
)]

use mosaico_core::{Encode, SequenceWriter, TopicLevelErrorPolicy};
use mosaico_ontology::{
    Acceleration, BatteryState, CameraInfo, FrameTransform, Header, MotionState, Pose, Quaternion,
    RobotJoint, Roi, StringData, Time, Transform, Vector2d, Vector3d, Velocity,
};

pub const T0: i64 = 1_700_000_000_000_000_000;
pub const ROWS: usize = 300;

fn header(i: usize) -> Header {
    Header {
        timestamp: i.is_multiple_of(3).then_some(Time {
            seconds: i as i32,
            nanoseconds: 5,
        }),
        frame_id: Some(format!("frame{i}")),
        sample_counter: (i % 3 == 1).then_some(i as u64),
    }
}

fn header_on(i: usize, every: usize) -> Option<Header> {
    i.is_multiple_of(every).then(|| header(i))
}

fn vector(x: f64) -> Vector3d {
    Vector3d {
        x,
        y: 1.0,
        z: 2.0,
        covariance: None,
        covariance_type: None,
        header: None,
    }
}

fn quaternion() -> Quaternion {
    Quaternion {
        x: 0.0,
        y: 0.0,
        z: 0.0,
        w: 1.0,
        covariance: Some(vec![0.5; 9]),
        covariance_type: None,
        header: None,
    }
}

fn plane(x: f64) -> Vector2d {
    Vector2d {
        x,
        y: 0.0,
        covariance: None,
        covariance_type: None,
        header: None,
    }
}

pub fn camera(i: usize) -> CameraInfo {
    CameraInfo {
        header: header_on(i, 2),
        height: 480,
        width: i as u32,
        distortion_model: "plumb_bob".into(),
        distortion_parameters: vec![0.1; i % 6],
        intrinsic_parameters: [i as f64; 9],
        rectification_parameters: [1.0; 9],
        projection_parameters: [2.0; 12],
        binning: i.is_multiple_of(2).then(|| plane(1.0)),
        roi: i.is_multiple_of(3).then(|| Roi {
            offset: plane(i as f64),
            height: 1,
            width: 2,
            do_rectify: i.is_multiple_of(2).then_some(i.is_multiple_of(4)),
        }),
    }
}

pub fn frames(i: usize) -> FrameTransform {
    let transform = |k: usize| Transform {
        translation: vector(k as f64),
        rotation: quaternion(),
        target_frame_id: (k != 2).then(|| format!("child{k}")),
        covariance: (k % 2 == 1).then(|| vec![0.25; 36]),
        covariance_type: (k % 2 == 1).then_some(2),
        header: header_on(i + k, 2),
    };
    FrameTransform {
        transforms: (0..i % 4).map(transform).collect(),
    }
}

pub fn joint(i: usize) -> RobotJoint {
    RobotJoint {
        header: header_on(i, 3),
        names: (0..i % 5).map(|k| format!("j{k}")).collect(),
        positions: vec![i as f64; i % 5],
        velocities: vec![0.0; i % 5],
        efforts: vec![],
    }
}

pub fn motion(i: usize) -> MotionState {
    MotionState {
        header: header_on(i, 2),
        pose: Pose {
            position: vector(i as f64),
            orientation: quaternion(),
            covariance: None,
            covariance_type: None,
            header: None,
        },
        velocity: Velocity {
            linear: (!i.is_multiple_of(3)).then(|| vector(1.0)),
            angular: (i.is_multiple_of(3) || i.is_multiple_of(2)).then(|| vector(2.0)),
            covariance: i.is_multiple_of(5).then(|| vec![0.5; 36]),
            covariance_type: i.is_multiple_of(5).then_some(1),
            header: header_on(i, 7),
        },
        target_frame_id: "base_link".into(),
        acceleration: (i % 4 == 1).then(|| Acceleration {
            linear: Some(vector(3.0)),
            angular: (i % 8 == 1).then(|| vector(4.0)),
            covariance: Some(vec![1.0; 36]),
            covariance_type: Some(4),
            header: header_on(i, 1),
        }),
        covariance: i.is_multiple_of(6).then(|| vec![2.0; 36]),
        covariance_type: (!i.is_multiple_of(6)).then_some(1),
    }
}

pub fn battery(i: usize) -> BatteryState {
    BatteryState {
        header: header_on(i, 2),
        voltage: i as f32,
        temperature: i.is_multiple_of(3).then_some(25.0),
        current: (i % 3 != 1).then_some(1.0),
        charge: i.is_multiple_of(2).then_some(1.5),
        capacity: i.is_multiple_of(4).then_some(10.0),
        design_capacity: i.is_multiple_of(5).then_some(20.0),
        percentage: 0.5,
        power_supply_status: 1,
        power_supply_health: 2,
        power_supply_technology: 3,
        present: true,
        location: "slot".into(),
        serial_number: format!("sn{i}"),
        cell_voltage: (!i.is_multiple_of(7)).then(|| vec![3.7; i % 3]),
        cell_temperature: (i % 2 == 1).then(|| vec![30.0; i % 3]),
    }
}

pub fn text(i: usize) -> StringData {
    StringData {
        data: "x".repeat(i % 7),
    }
}

async fn write<T: Encode>(writer: &mut SequenceWriter, make: fn(usize) -> T) {
    let topic = writer
        .topic_create_for::<T>(&format!("/{}", T::TAG), None, TopicLevelErrorPolicy::Raise)
        .await
        .unwrap();
    for i in 0..ROWS {
        topic.push(T0 + i as i64, &make(i)).await.unwrap();
    }
}

pub async fn write_all(writer: &mut SequenceWriter) {
    write(writer, camera).await;
    write(writer, frames).await;
    write(writer, joint).await;
    write(writer, motion).await;
    write(writer, battery).await;
    write(writer, text).await;
}
