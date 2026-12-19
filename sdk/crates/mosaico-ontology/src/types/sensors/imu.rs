use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_schema::Fields;
use mosaico_core::at;
use mosaico_core::build::{Nested, struct_field};
use mosaico_core::columns::{OptionalStruct, RequiredStruct};
use mosaico_core::{Decode, Encode, Ontology, RecordBuilder, Result};

use crate::types::data::geometry::{
    Quaternion, QuaternionBuilder, QuaternionColumns, QuaternionView, Vector3d, Vector3dBuilder,
    Vector3dColumns, Vector3dView,
};
use crate::types::data::header::{
    Header, HeaderColumns, HeaderView, OptionalHeader, check_header, header_field, header_size,
};

/// An inertial measurement: linear acceleration and angular velocity, with an optional
/// orientation estimate.
///
/// It is the model used to write IMU data, for example with
/// [`TopicDataWriter::push`](mosaico_core::TopicDataWriter::push); reads give an [`ImuView`] of
/// each row. It matches the Python class `IMU`, and its topics have the ontology tag `IMU`.
///
/// # Examples
///
/// ```
/// use mosaico_ontology::{Imu, Quaternion, Vector3d};
///
/// let imu = Imu {
///     header: None,
///     acceleration: Vector3d::new(0.0, 0.0, 9.81),
///     angular_velocity: Vector3d::new(0.0, 0.0, 0.2),
///     orientation: Some(Quaternion::new(0.0, 0.0, 0.0, 1.0)),
/// };
/// assert_eq!(imu.acceleration.z, 9.81);
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct Imu {
    /// Optional metadata of the measurement: timestamp, reference frame and sample counter.
    pub header: Option<Header>,
    /// The linear acceleration `[ax, ay, az]`, in m/s².
    pub acceleration: Vector3d,
    /// The angular velocity `[wx, wy, wz]`, in rad/s.
    pub angular_velocity: Vector3d,
    /// The estimated orientation as a quaternion `[qx, qy, qz, qw]`, if the sensor gives one.
    pub orientation: Option<Quaternion>,
}

pub struct ImuColumns {
    header: OptionalStruct<HeaderColumns>,
    acceleration: RequiredStruct<Vector3dColumns>,
    angular_velocity: RequiredStruct<Vector3dColumns>,
    orientation: OptionalStruct<QuaternionColumns>,
}

/// A view of one [`Imu`] row of an Arrow record batch, read in place without copying.
///
/// Data streamers give one per message, such as the `data` of each
/// [`mosaico_core::Message`] of a [`mosaico_core::TopicDataStreamer`].
/// [`to_model`](Self::to_model) copies the row into an owned [`Imu`].
///
/// The names and types of the columns are checked once per batch, before any view is made.
/// The accessors that return [`Result`] then fail only when a required field is null in this
/// row, with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema). Those that return
/// [`Option`] give `None` when the field is null or the batch has no such column.
#[derive(Clone, Copy)]
pub struct ImuView<'a> {
    columns: &'a ImuColumns,
    row: usize,
}

impl<'a> ImuView<'a> {
    /// Returns the header, or `None` if the row has none.
    #[must_use]
    pub fn header(&self) -> Option<HeaderView<'a>> {
        let columns = self.columns.header.get(self.row)?;
        Some(HeaderView::new(columns, self.row))
    }

    /// Returns the linear acceleration, in m/s².
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the acceleration is
    /// null in this row.
    pub fn acceleration(&self) -> Result<Vector3dView<'a>> {
        let columns = self.columns.acceleration.get(self.row)?;
        Ok(Vector3dView::new(columns, self.row))
    }

    /// Returns the angular velocity, in rad/s.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the angular velocity is
    /// null in this row.
    pub fn angular_velocity(&self) -> Result<Vector3dView<'a>> {
        let columns = self.columns.angular_velocity.get(self.row)?;
        Ok(Vector3dView::new(columns, self.row))
    }

    /// Returns the estimated orientation, or `None` if the row has none.
    #[must_use]
    pub fn orientation(&self) -> Option<QuaternionView<'a>> {
        let columns = self.columns.orientation.get(self.row)?;
        Some(QuaternionView::new(columns, self.row))
    }

    /// Copies the row into an owned [`Imu`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if a required value is
    /// null in this row or a list holds a null item.
    pub fn to_model(&self) -> Result<Imu> {
        Ok(Imu {
            header: self.header().map(|h| h.to_model()).transpose()?,
            acceleration: self.acceleration()?.to_model()?,
            angular_velocity: self.angular_velocity()?.to_model()?,
            orientation: self.orientation().map(|o| o.to_model()).transpose()?,
        })
    }
}

impl Ontology for Imu {
    const TAG: &'static str = "IMU";
}

impl Decode for Imu {
    type Columns = ImuColumns;
    type View<'a> = ImuView<'a>;

    fn columns(batch: &RecordBatch) -> Result<ImuColumns> {
        let array = StructArray::from(batch.clone());
        Ok(ImuColumns {
            header: OptionalStruct::new(&array, "", "header", HeaderColumns::new)?,
            acceleration: RequiredStruct::new(&array, "", "acceleration", Vector3dColumns::new)?,
            angular_velocity: RequiredStruct::new(
                &array,
                "",
                "angular_velocity",
                Vector3dColumns::new,
            )?,
            orientation: OptionalStruct::new(&array, "", "orientation", QuaternionColumns::new)?,
        })
    }

    fn view(columns: &ImuColumns, row: usize) -> ImuView<'_> {
        ImuView { columns, row }
    }

    fn from_view(view: &ImuView<'_>) -> Result<Imu> {
        view.to_model()
    }
}

/// Collects [`Imu`] values into the Arrow columns of a record batch.
///
/// It is the [`RecordBuilder`] of [`Imu`]: a [`TopicDataWriter`](mosaico_core::TopicDataWriter)
/// uses it to turn pushed values into record batches, so most code never needs it.
/// [`append`](RecordBuilder::append) adds one value, and [`finish`](RecordBuilder::finish)
/// returns the name and the column of each field of [`Encode::fields`], and leaves the builder
/// empty. The builder does not check the values: call [`Encode::check`] first, as
/// [`TopicDataWriter::push`](mosaico_core::TopicDataWriter::push) does.
#[derive(Default)]
pub struct ImuBuilder {
    header: OptionalHeader,
    acceleration: Nested<Vector3d, Vector3dBuilder>,
    angular_velocity: Nested<Vector3d, Vector3dBuilder>,
    orientation: Nested<Quaternion, QuaternionBuilder>,
}

impl RecordBuilder<Imu> for ImuBuilder {
    fn append(&mut self, value: &Imu) {
        self.header.append(value.header.as_ref());
        self.acceleration.append(Some(&value.acceleration));
        self.angular_velocity.append(Some(&value.angular_velocity));
        self.orientation.append(value.orientation.as_ref());
    }

    fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
        vec![
            ("header", self.header.finish()),
            ("acceleration", self.acceleration.finish()),
            ("angular_velocity", self.angular_velocity.finish()),
            ("orientation", self.orientation.finish()),
        ]
    }
}

impl Encode for Imu {
    type Builder = ImuBuilder;

    fn fields() -> Fields {
        Fields::from(vec![
            header_field(),
            struct_field::<Vector3d, Vector3dBuilder>("acceleration", false),
            struct_field::<Vector3d, Vector3dBuilder>("angular_velocity", false),
            struct_field::<Quaternion, QuaternionBuilder>("orientation", true),
        ])
    }

    fn size(&self) -> usize {
        header_size(self.header.as_ref())
            + Vector3d::size(Some(&self.acceleration))
            + Vector3d::size(Some(&self.angular_velocity))
            + Quaternion::size(self.orientation.as_ref())
    }

    fn check(&self) -> Result<()> {
        check_header(self.header.as_ref())?;
        at("acceleration", self.acceleration.check())?;
        at("angular_velocity", self.angular_velocity.check())?;
        self.orientation
            .as_ref()
            .map_or(Ok(()), |orientation| at("orientation", orientation.check()))
    }
}
