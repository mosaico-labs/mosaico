use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Fields};
use mosaico_core::at;
use mosaico_core::build::{Nested, StructBuilder, struct_field};
use mosaico_core::columns::{OptionalStruct, RequiredString, RequiredStruct};
use mosaico_core::{Encode, Error, Format, Ontology, RecordBuilder, Result};

use crate::types::data::geometry::{
    Extras, ExtrasBuilder, Pose, PoseBuilder, PoseColumns, PoseView, Vector3d, Vector3dBuilder,
    Vector3dColumns, Vector3dView, extras_size,
};
use crate::types::data::header::{Header, HeaderView, check_header};

macro_rules! linear_angular {
    ($name:ident, $columns:ident, $view:ident, $builder:ident) => {
        #[derive(Debug, Clone, Default, PartialEq)]
        pub struct $name {
            pub linear: Option<Vector3d>,
            pub angular: Option<Vector3d>,
            pub covariance: Option<Vec<f64>>,
            pub covariance_type: Option<i16>,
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

        #[derive(Clone, Copy)]
        pub struct $view<'a> {
            columns: &'a $columns,
            row: usize,
        }

        impl<'a> $view<'a> {
            pub(crate) fn new(columns: &'a $columns, row: usize) -> Self {
                Self { columns, row }
            }

            pub fn linear(&self) -> Option<Vector3dView<'a>> {
                let columns = self.columns.linear.get(self.row)?;
                Some(Vector3dView::new(columns, self.row))
            }

            pub fn angular(&self) -> Option<Vector3dView<'a>> {
                let columns = self.columns.angular.get(self.row)?;
                Some(Vector3dView::new(columns, self.row))
            }

            pub fn covariance(&self) -> Result<Option<&'a [f64]>> {
                self.columns.extras.covariance(self.row)
            }

            pub fn covariance_type(&self) -> Option<i16> {
                self.columns.extras.covariance_type(self.row)
            }

            pub fn header(&self) -> Option<HeaderView<'a>> {
                self.columns.extras.header(self.row)
            }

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
            pub(crate) fn size(&self) -> usize {
                self.linear.as_ref().map_or(0, Vector3d::size)
                    + self.angular.as_ref().map_or(0, Vector3d::size)
                    + extras_size(&self.covariance, &self.header)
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
                check_header(&self.header)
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
                let mut columns = self.extras.finish();
                columns.push(self.linear.finish());
                columns.push(self.angular.finish());
                columns
            }
        }
    };
}

linear_angular!(Velocity, VelocityColumns, VelocityView, VelocityBuilder);
linear_angular!(
    Acceleration,
    AccelerationColumns,
    AccelerationView,
    AccelerationBuilder
);

#[derive(Debug, Clone, PartialEq)]
pub struct MotionState {
    pub header: Option<Header>,
    pub pose: Pose,
    pub velocity: Velocity,
    pub target_frame_id: String,
    pub acceleration: Option<Acceleration>,
    pub covariance: Option<Vec<f64>>,
    pub covariance_type: Option<i16>,
}

pub struct MotionStateColumns {
    extras: Extras,
    pose: RequiredStruct<PoseColumns>,
    velocity: RequiredStruct<VelocityColumns>,
    target_frame_id: RequiredString,
    acceleration: OptionalStruct<AccelerationColumns>,
}

#[derive(Clone, Copy)]
pub struct MotionStateView<'a> {
    columns: &'a MotionStateColumns,
    row: usize,
}

impl<'a> MotionStateView<'a> {
    pub fn header(&self) -> Option<HeaderView<'a>> {
        self.columns.extras.header(self.row)
    }

    pub fn pose(&self) -> Result<PoseView<'a>> {
        let columns = self.columns.pose.get(self.row)?;
        Ok(PoseView::new(columns, self.row))
    }

    pub fn velocity(&self) -> Result<VelocityView<'a>> {
        let columns = self.columns.velocity.get(self.row)?;
        Ok(VelocityView::new(columns, self.row))
    }

    pub fn target_frame_id(&self) -> Result<&'a str> {
        self.columns.target_frame_id.get(self.row)
    }

    pub fn acceleration(&self) -> Option<AccelerationView<'a>> {
        let columns = self.columns.acceleration.get(self.row)?;
        Some(AccelerationView::new(columns, self.row))
    }

    pub fn covariance(&self) -> Result<Option<&'a [f64]>> {
        self.columns.extras.covariance(self.row)
    }

    pub fn covariance_type(&self) -> Option<i16> {
        self.columns.extras.covariance_type(self.row)
    }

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

    fn finish(&mut self) -> Vec<ArrayRef> {
        let mut columns = self.extras.finish();
        columns.push(self.pose.finish());
        columns.push(self.velocity.finish());
        columns.push(Arc::new(self.target_frame_id.finish()));
        columns.push(self.acceleration.finish());
        columns
    }
}

impl Encode for MotionState {
    const FORMAT: Format = Format::Default;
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
            + self.velocity.size()
            + self.target_frame_id.len()
            + self.acceleration.as_ref().map_or(0, Acceleration::size)
            + extras_size(&self.covariance, &self.header)
    }

    fn check(&self) -> Result<()> {
        at("pose", self.pose.check())?;
        at("velocity", self.velocity.check())?;
        self.acceleration.as_ref().map_or(Ok(()), |acceleration| {
            at("acceleration", acceleration.check())
        })?;
        check_header(&self.header)
    }
}
