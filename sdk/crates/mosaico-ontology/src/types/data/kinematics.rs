use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Fields};
use mosaico_core::at;
use mosaico_core::build::{Nested, StructBuilder, struct_field};
use mosaico_core::columns::{OptionalStruct, RequiredString, RequiredStruct};
use mosaico_core::{Decode, Encode, Error, Ontology, RecordBuilder, Result};

use crate::types::data::geometry::{
    Extras, ExtrasBuilder, Pose, PoseBuilder, PoseColumns, PoseView, Vector3d, Vector3dBuilder,
    Vector3dColumns, Vector3dView, extras_size,
};
use crate::types::data::header::{Header, HeaderView, check_header};

macro_rules! linear_angular {
    ($(#[$meta:meta])* $name:ident, $columns:ident, $view:ident, $builder:ident) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Default, PartialEq)]
        pub struct $name {
            /// The linear part, along the x, y and z axes, or `None` if not given.
            pub linear: Option<Vector3d>,
            /// The angular part, about the x, y and z axes, or `None` if not given.
            pub angular: Option<Vector3d>,
            /// Optional flattened covariance matrix of the measurement.
            ///
            /// Its size depends on the data source; the SDK does not check it.
            pub covariance: Option<Vec<f64>>,
            /// Optional code for how the covariance matrix is parameterized.
            ///
            /// Its values are defined by the application or the data source.
            pub covariance_type: Option<i16>,
            /// Optional metadata of the measurement: timestamp, reference frame and sample counter.
            pub header: Option<Header>,
        }

        pub(crate) struct $columns {
            linear: OptionalStruct<Vector3dColumns>,
            angular: OptionalStruct<Vector3dColumns>,
            extras: Extras,
        }

        impl $columns {
            pub(crate) fn new(array: &StructArray, path: &str) -> Result<Self> {
                Ok(Self {
                    linear: OptionalStruct::new(array, path, "linear", Vector3dColumns::new)?,
                    angular: OptionalStruct::new(array, path, "angular", Vector3dColumns::new)?,
                    extras: Extras::new(array, path)?,
                })
            }
        }

        #[doc = concat!(
            "A read-only view of one [`",
            stringify!($name),
            "`] inside an Arrow record batch."
        )]
        ///
        /// The view reads the values in place, without copying them, and
        /// [`to_model`](Self::to_model) copies them into an owned value. Get one from a
        /// [`MotionStateView`].
        ///
        /// Column types are checked once per record batch when the batch is read, so the
        /// accessors fail only on the values of this row. Both parts are optional:
        /// [`linear`](Self::linear) and [`angular`](Self::angular) return `None` when a part is
        /// null or its column is missing, like the other optional values.
        /// [`covariance`](Self::covariance) returns an error of kind
        /// [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) when the list contains a null
        /// item, and [`to_model`](Self::to_model) fails on the same errors, including those of
        /// the nested views.
        #[derive(Clone, Copy)]
        pub struct $view<'a> {
            columns: &'a $columns,
            row: usize,
        }

        impl<'a> $view<'a> {
            pub(crate) fn new(columns: &'a $columns, row: usize) -> Self {
                Self { columns, row }
            }

            /// Returns the linear part, or `None` if it is not set.
            pub fn linear(&self) -> Option<Vector3dView<'a>> {
                let columns = self.columns.linear.get(self.row)?;
                Some(Vector3dView::new(columns, self.row))
            }

            /// Returns the angular part, or `None` if it is not set.
            pub fn angular(&self) -> Option<Vector3dView<'a>> {
                let columns = self.columns.angular.get(self.row)?;
                Some(Vector3dView::new(columns, self.row))
            }

            /// Returns the flattened covariance matrix, or `None` if it is not set.
            ///
            /// # Errors
            ///
            /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the covariance
            /// list holds a null item.
            pub fn covariance(&self) -> Result<Option<&'a [f64]>> {
                self.columns.extras.covariance(self.row)
            }

            /// Returns the covariance type code, or `None` if it is not set.
            pub fn covariance_type(&self) -> Option<i16> {
                self.columns.extras.covariance_type(self.row)
            }

            /// Returns the header, or `None` if it is not set.
            pub fn header(&self) -> Option<HeaderView<'a>> {
                self.columns.extras.header(self.row)
            }

            #[doc = concat!("Copies the values into an owned [`", stringify!($name), "`].")]
            ///
            /// # Errors
            ///
            /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if a required
            /// value is null in this row or a list holds a null item.
            pub fn to_model(&self) -> Result<$name> {
                Ok($name {
                    linear: self.linear().map(|v| v.to_model()).transpose()?,
                    angular: self.angular().map(|v| v.to_model()).transpose()?,
                    covariance: self.covariance()?.map(<[f64]>::to_vec),
                    covariance_type: self.covariance_type(),
                    header: self.header().map(|h| h.to_model()).transpose()?,
                })
            }
        }

        impl $name {
            pub(crate) fn size(value: Option<&Self>) -> usize {
                Vector3d::size(value.and_then(|v| v.linear.as_ref()))
                    + Vector3d::size(value.and_then(|v| v.angular.as_ref()))
                    + extras_size(
                        value.and_then(|v| v.covariance.as_deref()),
                        value.and_then(|v| v.header.as_ref()),
                    )
            }

            pub(crate) fn check(&self) -> Result<()> {
                if self.linear.is_none() && self.angular.is_none() {
                    return Err(Error::invalid_argument(concat!(
                        stringify!($name),
                        " must have 'linear' or 'angular'"
                    )));
                }
                self.linear
                    .as_ref()
                    .map_or(Ok(()), |linear| at("linear", linear.check()))?;
                self.angular
                    .as_ref()
                    .map_or(Ok(()), |angular| at("angular", angular.check()))?;
                check_header(self.header.as_ref())
            }
        }

        #[derive(Default)]
        pub(crate) struct $builder {
            extras: ExtrasBuilder,
            linear: Nested<Vector3d, Vector3dBuilder>,
            angular: Nested<Vector3d, Vector3dBuilder>,
        }

        impl StructBuilder<$name> for $builder {
            fn fields() -> Fields {
                let mut fields = ExtrasBuilder::fields();
                fields.extend([
                    struct_field::<Vector3d, Vector3dBuilder>("linear", true),
                    struct_field::<Vector3d, Vector3dBuilder>("angular", true),
                ]);
                Fields::from(fields)
            }

            fn append(&mut self, value: Option<&$name>) {
                self.extras.append(
                    value.and_then(|v| v.header.as_ref()),
                    value.and_then(|v| v.covariance.as_deref()),
                    value.and_then(|v| v.covariance_type),
                );
                self.linear.append(value.and_then(|v| v.linear.as_ref()));
                self.angular.append(value.and_then(|v| v.angular.as_ref()));
            }

            fn finish(&mut self) -> Vec<ArrayRef> {
                let mut columns = Vec::from(self.extras.finish());
                columns.push(self.linear.finish());
                columns.push(self.angular.finish());
                columns
            }
        }
    };
}

linear_angular!(
    /// A 6-degree-of-freedom velocity, also called a twist, split into a linear and an angular
    /// part.
    ///
    /// The linear part is usually in meters per second and the angular part in radians per
    /// second. At least one of the two must be set: pushing a [`MotionState`] whose velocity
    /// has neither fails with
    /// [`ErrorKind::InvalidArgument`](mosaico_core::ErrorKind::InvalidArgument). The `Default`
    /// value has neither, so start from it with struct update syntax, as in the [`MotionState`]
    /// example.
    Velocity,
    VelocityColumns,
    VelocityView,
    VelocityBuilder
);
linear_angular!(
    /// A 6-degree-of-freedom acceleration, split into a linear and an angular part.
    ///
    /// The linear part is usually in meters per second squared and the angular part in radians
    /// per second squared. At least one of the two must be set: pushing a [`MotionState`] whose
    /// acceleration has neither fails with
    /// [`ErrorKind::InvalidArgument`](mosaico_core::ErrorKind::InvalidArgument).
    Acceleration,
    AccelerationColumns,
    AccelerationView,
    AccelerationBuilder
);

/// The kinematic state of an object: its pose, velocity and optional acceleration in one
/// message.
///
/// It matches the Python `MotionState` class, and its ontology tag ([`Ontology::TAG`]) is
/// `"MotionState"`. It suits trajectory tracking, the output of state estimators such as Kalman
/// filters or SLAM, and ground truth from simulation.
///
/// [`TopicDataWriter::push`] checks the value and fails with [`ErrorKind::InvalidArgument`]
/// when the velocity, or the acceleration if set, has neither a linear nor an angular part, or
/// when a header timestamp in it has `nanoseconds` of 1,000,000,000 or more.
///
/// # Example
///
/// ```
/// use mosaico_ontology::{Header, MotionState, Point3d, Pose, Quaternion, Vector3d, Velocity};
///
/// let state = MotionState {
///     header: Some(Header {
///         frame_id: Some("odom".into()),
///         ..Header::default()
///     }),
///     pose: Pose {
///         position: Point3d::new(1.0, 2.0, 0.0),
///         orientation: Quaternion::new(0.0, 0.0, 0.0, 1.0),
///         covariance: None,
///         covariance_type: None,
///         header: None,
///     },
///     velocity: Velocity {
///         linear: Some(Vector3d::new(0.5, 0.0, 0.0)),
///         ..Velocity::default()
///     },
///     target_frame_id: "base_link".into(),
///     acceleration: None,
///     covariance: None,
///     covariance_type: None,
/// };
/// ```
///
/// [`TopicDataWriter::push`]: mosaico_core::TopicDataWriter::push
/// [`ErrorKind::InvalidArgument`]: mosaico_core::ErrorKind::InvalidArgument
#[derive(Debug, Clone, PartialEq)]
pub struct MotionState {
    /// Optional metadata of the measurement: timestamp, reference frame and sample counter.
    pub header: Option<Header>,
    /// The pose: current position and orientation.
    pub pose: Pose,
    /// The velocity, also called twist.
    pub velocity: Velocity,
    /// The identifier of the child coordinate frame, the frame attached to the moving object,
    /// for example `base_link`. The header's `frame_id`, for example `odom`, usually names the
    /// frame in which the pose is given.
    pub target_frame_id: String,
    /// The acceleration, or `None` if not given.
    pub acceleration: Option<Acceleration>,
    /// Optional flattened covariance matrix of the pose, velocity and acceleration together.
    ///
    /// Its size depends on the data source; the SDK does not check it.
    pub covariance: Option<Vec<f64>>,
    /// Optional code for how the covariance matrix is parameterized.
    ///
    /// Its values are defined by the application or the data source.
    pub covariance_type: Option<i16>,
}

pub struct MotionStateColumns {
    extras: Extras,
    pose: RequiredStruct<PoseColumns>,
    velocity: RequiredStruct<VelocityColumns>,
    target_frame_id: RequiredString,
    acceleration: OptionalStruct<AccelerationColumns>,
}

/// A read-only view of one [`MotionState`] record inside an Arrow record batch.
///
/// When you read a topic with [`TopicHandler::get_data_streamer`], each [`Message::data`] is
/// such a view. It reads the values in place, without copying them, and
/// [`to_model`](Self::to_model) copies them into an owned [`MotionState`].
///
/// Column types, and the presence of required columns, are checked once per record batch when
/// the batch is read, so the accessors fail only on the values of this row. They return an
/// error of kind [`ErrorKind::Schema`] when the pose, the velocity or `target_frame_id` is
/// null, or when the covariance list contains a null item; optional values that are null, or
/// whose column is missing, are returned as `None`. [`to_model`](Self::to_model) fails on the
/// same errors, including those of the nested views.
///
/// [`TopicHandler::get_data_streamer`]: mosaico_core::TopicHandler::get_data_streamer
/// [`Message::data`]: mosaico_core::Message::data
/// [`ErrorKind::Schema`]: mosaico_core::ErrorKind::Schema
#[derive(Clone, Copy)]
pub struct MotionStateView<'a> {
    columns: &'a MotionStateColumns,
    row: usize,
}

impl<'a> MotionStateView<'a> {
    /// Returns the header, or `None` if it is not set.
    #[must_use]
    pub fn header(&self) -> Option<HeaderView<'a>> {
        self.columns.extras.header(self.row)
    }

    /// Returns the pose.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the pose is null in
    /// this row.
    pub fn pose(&self) -> Result<PoseView<'a>> {
        let columns = self.columns.pose.get(self.row)?;
        Ok(PoseView::new(columns, self.row))
    }

    /// Returns the velocity.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the velocity is null in
    /// this row.
    pub fn velocity(&self) -> Result<VelocityView<'a>> {
        let columns = self.columns.velocity.get(self.row)?;
        Ok(VelocityView::new(columns, self.row))
    }

    /// Returns the identifier of the child coordinate frame, the frame attached to the moving
    /// object.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if `target_frame_id` is
    /// null in this row.
    pub fn target_frame_id(&self) -> Result<&'a str> {
        self.columns.target_frame_id.get(self.row)
    }

    /// Returns the acceleration, or `None` if it is not set.
    #[must_use]
    pub fn acceleration(&self) -> Option<AccelerationView<'a>> {
        let columns = self.columns.acceleration.get(self.row)?;
        Some(AccelerationView::new(columns, self.row))
    }

    /// Returns the flattened covariance matrix, or `None` if it is not set.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the covariance list
    /// holds a null item.
    pub fn covariance(&self) -> Result<Option<&'a [f64]>> {
        self.columns.extras.covariance(self.row)
    }

    /// Returns the covariance type code, or `None` if it is not set.
    #[must_use]
    pub fn covariance_type(&self) -> Option<i16> {
        self.columns.extras.covariance_type(self.row)
    }

    /// Copies the state into an owned [`MotionState`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if a required value is
    /// null in this row or a list holds a null item.
    pub fn to_model(&self) -> Result<MotionState> {
        Ok(MotionState {
            header: self.header().map(|h| h.to_model()).transpose()?,
            pose: self.pose()?.to_model()?,
            velocity: self.velocity()?.to_model()?,
            target_frame_id: self.target_frame_id()?.to_owned(),
            acceleration: self.acceleration().map(|a| a.to_model()).transpose()?,
            covariance: self.covariance()?.map(<[f64]>::to_vec),
            covariance_type: self.covariance_type(),
        })
    }
}

impl Ontology for MotionState {
    const TAG: &'static str = "MotionState";
}

impl Decode for MotionState {
    type Columns = MotionStateColumns;
    type View<'a> = MotionStateView<'a>;

    fn columns(batch: &RecordBatch) -> Result<MotionStateColumns> {
        let array = StructArray::from(batch.clone());
        Ok(MotionStateColumns {
            extras: Extras::new(&array, "")?,
            pose: RequiredStruct::new(&array, "", "pose", PoseColumns::new)?,
            velocity: RequiredStruct::new(&array, "", "velocity", VelocityColumns::new)?,
            target_frame_id: RequiredString::new(&array, "", "target_frame_id")?,
            acceleration: OptionalStruct::new(
                &array,
                "",
                "acceleration",
                AccelerationColumns::new,
            )?,
        })
    }

    fn view(columns: &MotionStateColumns, row: usize) -> MotionStateView<'_> {
        MotionStateView { columns, row }
    }

    fn from_view(view: &MotionStateView<'_>) -> Result<MotionState> {
        view.to_model()
    }
}

/// Collects [`MotionState`] values into the Arrow columns of a record batch.
///
/// It is the [`Encode::Builder`] of [`MotionState`]: [`TopicDataWriter::push`] uses it to
/// buffer the values you push, so you rarely need it directly. [`RecordBuilder::finish`]
/// returns the name and the column of each field of [`Encode::fields`], without the
/// `timestamp_ns` column that the topic writer adds. The builder does not check the values:
/// call [`Encode::check`] first, as [`TopicDataWriter::push`] does.
///
/// [`TopicDataWriter::push`]: mosaico_core::TopicDataWriter::push
#[derive(Default)]
pub struct MotionStateBuilder {
    extras: ExtrasBuilder,
    pose: Nested<Pose, PoseBuilder>,
    velocity: Nested<Velocity, VelocityBuilder>,
    target_frame_id: StringBuilder,
    acceleration: Nested<Acceleration, AccelerationBuilder>,
}

impl RecordBuilder<MotionState> for MotionStateBuilder {
    fn append(&mut self, value: &MotionState) {
        self.extras.append(
            value.header.as_ref(),
            value.covariance.as_deref(),
            value.covariance_type,
        );
        self.pose.append(Some(&value.pose));
        self.velocity.append(Some(&value.velocity));
        self.target_frame_id.append_value(&value.target_frame_id);
        self.acceleration.append(value.acceleration.as_ref());
    }

    fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
        let [header, covariance, covariance_type] = self.extras.finish();
        vec![
            ("header", header),
            ("covariance", covariance),
            ("covariance_type", covariance_type),
            ("pose", self.pose.finish()),
            ("velocity", self.velocity.finish()),
            ("target_frame_id", Arc::new(self.target_frame_id.finish())),
            ("acceleration", self.acceleration.finish()),
        ]
    }
}

impl Encode for MotionState {
    type Builder = MotionStateBuilder;

    fn fields() -> Fields {
        let mut fields = ExtrasBuilder::fields();
        fields.extend([
            struct_field::<Pose, PoseBuilder>("pose", false),
            struct_field::<Velocity, VelocityBuilder>("velocity", false),
            Field::new("target_frame_id", DataType::Utf8, false),
            struct_field::<Acceleration, AccelerationBuilder>("acceleration", true),
        ]);
        Fields::from(fields)
    }

    fn size(&self) -> usize {
        self.pose.size()
            + Velocity::size(Some(&self.velocity))
            + 4
            + self.target_frame_id.len()
            + Acceleration::size(self.acceleration.as_ref())
            + extras_size(self.covariance.as_deref(), self.header.as_ref())
    }

    fn check(&self) -> Result<()> {
        at("pose", self.pose.check())?;
        at("velocity", self.velocity.check())?;
        self.acceleration.as_ref().map_or(Ok(()), |acceleration| {
            at("acceleration", acceleration.check())
        })?;
        check_header(self.header.as_ref())
    }
}
