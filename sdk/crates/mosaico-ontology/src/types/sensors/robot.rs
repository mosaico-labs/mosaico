use std::sync::Arc;

use arrow_array::builder::{Float64Builder, ListBuilder, StringBuilder};
use arrow_array::types::Float64Type;
use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_schema::{DataType, Fields};
use mosaico_core::build::{append_list, list_field};
use mosaico_core::columns::{OptionalStruct, RequiredList, RequiredStringList};
use mosaico_core::{Decode, Encode, Ontology, RecordBuilder, Result};

use crate::types::data::header::{
    Header, HeaderColumns, HeaderView, OptionalHeader, check_header, header_field, header_size,
};

/// The state of a robot's joints at one instant: positions, velocities and efforts.
///
/// The lists are aligned by index: `names[i]` names the joint whose state is
/// `positions[i]`, `velocities[i]` and `efforts[i]`. Their lengths are not checked. Units
/// depend on the joint: radians for a revolute joint, meters for a prismatic one. Reads give
/// a [`RobotJointView`] of each row. It matches the Python class of the same name, and its
/// topics have the ontology tag `RobotJoint`.
#[derive(Debug, Clone, PartialEq)]
pub struct RobotJoint {
    /// Optional metadata of the measurement: timestamp, reference frame and sample counter.
    pub header: Option<Header>,
    /// The names of the joints.
    pub names: Vec<String>,
    /// The position of each joint, in rad or m.
    pub positions: Vec<f64>,
    /// The velocity of each joint, in rad/s or m/s.
    pub velocities: Vec<f64>,
    /// The effort applied to each joint: a torque in N·m or a force in N.
    pub efforts: Vec<f64>,
}

pub struct RobotJointColumns {
    header: OptionalStruct<HeaderColumns>,
    names: RequiredStringList,
    positions: RequiredList<Float64Type>,
    velocities: RequiredList<Float64Type>,
    efforts: RequiredList<Float64Type>,
}

/// A view of one [`RobotJoint`] row of an Arrow record batch, read in place without
/// copying.
///
/// Data streamers give one per message, such as the `data` of each
/// [`mosaico_core::Message`] of a [`mosaico_core::TopicDataStreamer`].
/// [`to_model`](Self::to_model) copies the row into an owned [`RobotJoint`].
///
/// The names and types of the columns are checked once per batch, before any view is made.
/// The accessors that return [`Result`] then fail only on the values of this row, with
/// [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema): when a list is null or holds a
/// null item. [`header`](Self::header) gives `None` when the row has no header.
#[derive(Clone, Copy)]
pub struct RobotJointView<'a> {
    columns: &'a RobotJointColumns,
    row: usize,
}

impl<'a> RobotJointView<'a> {
    /// Returns the header, or `None` if the row has none.
    #[must_use]
    pub fn header(&self) -> Option<HeaderView<'a>> {
        let columns = self.columns.header.get(self.row)?;
        Some(HeaderView::new(columns, self.row))
    }

    /// Returns an iterator over the names of the joints.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the list of names is
    /// null in this row or holds a null item.
    pub fn names(&self) -> Result<impl ExactSizeIterator<Item = &'a str> + Clone + 'a> {
        self.columns.names.get(self.row)
    }

    /// Returns the position of each joint, in rad or m.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the list of positions
    /// is null in this row or holds a null item.
    pub fn positions(&self) -> Result<&'a [f64]> {
        self.columns.positions.get(self.row)
    }

    /// Returns the velocity of each joint, in rad/s or m/s.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the list of velocities
    /// is null in this row or holds a null item.
    pub fn velocities(&self) -> Result<&'a [f64]> {
        self.columns.velocities.get(self.row)
    }

    /// Returns the effort applied to each joint, in N·m or N.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the list of efforts is
    /// null in this row or holds a null item.
    pub fn efforts(&self) -> Result<&'a [f64]> {
        self.columns.efforts.get(self.row)
    }

    /// Copies the row into an owned [`RobotJoint`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if a required value is
    /// null in this row or a list holds a null item.
    pub fn to_model(&self) -> Result<RobotJoint> {
        Ok(RobotJoint {
            header: self.header().map(|h| h.to_model()).transpose()?,
            names: self.names()?.map(str::to_owned).collect(),
            positions: self.positions()?.to_vec(),
            velocities: self.velocities()?.to_vec(),
            efforts: self.efforts()?.to_vec(),
        })
    }
}

impl Ontology for RobotJoint {
    const TAG: &'static str = "RobotJoint";
}

impl Decode for RobotJoint {
    type Columns = RobotJointColumns;
    type View<'a> = RobotJointView<'a>;

    fn columns(batch: &RecordBatch) -> Result<RobotJointColumns> {
        let array = StructArray::from(batch.clone());
        Ok(RobotJointColumns {
            header: OptionalStruct::new(&array, "", "header", HeaderColumns::new)?,
            names: RequiredStringList::new(&array, "", "names")?,
            positions: RequiredList::new(&array, "", "positions")?,
            velocities: RequiredList::new(&array, "", "velocities")?,
            efforts: RequiredList::new(&array, "", "efforts")?,
        })
    }

    fn view(columns: &RobotJointColumns, row: usize) -> RobotJointView<'_> {
        RobotJointView { columns, row }
    }

    fn from_view(view: &RobotJointView<'_>) -> Result<RobotJoint> {
        view.to_model()
    }
}

/// Collects [`RobotJoint`] values into the Arrow columns of a record batch.
///
/// It is the [`RecordBuilder`] of [`RobotJoint`]: a
/// [`TopicDataWriter`](mosaico_core::TopicDataWriter) uses it to turn pushed values into record
/// batches, so most code never needs it. [`append`](RecordBuilder::append) adds one value, and
/// [`finish`](RecordBuilder::finish) returns the name and the column of each field of
/// [`Encode::fields`], and leaves the builder empty. The builder does not check the values:
/// call [`Encode::check`] first, as
/// [`TopicDataWriter::push`](mosaico_core::TopicDataWriter::push) does.
#[derive(Default)]
pub struct RobotJointBuilder {
    header: OptionalHeader,
    names: ListBuilder<StringBuilder>,
    positions: ListBuilder<Float64Builder>,
    velocities: ListBuilder<Float64Builder>,
    efforts: ListBuilder<Float64Builder>,
}

impl RecordBuilder<RobotJoint> for RobotJointBuilder {
    fn append(&mut self, value: &RobotJoint) {
        self.header.append(value.header.as_ref());
        for name in &value.names {
            self.names.values().append_value(name);
        }
        self.names.append(true);
        append_list(&mut self.positions, Some(&value.positions));
        append_list(&mut self.velocities, Some(&value.velocities));
        append_list(&mut self.efforts, Some(&value.efforts));
    }

    fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
        vec![
            ("header", self.header.finish()),
            ("names", Arc::new(self.names.finish())),
            ("positions", Arc::new(self.positions.finish())),
            ("velocities", Arc::new(self.velocities.finish())),
            ("efforts", Arc::new(self.efforts.finish())),
        ]
    }
}

impl Encode for RobotJoint {
    type Builder = RobotJointBuilder;

    fn fields() -> Fields {
        Fields::from(vec![
            header_field(),
            list_field("names", DataType::Utf8, false),
            list_field("positions", DataType::Float64, false),
            list_field("velocities", DataType::Float64, false),
            list_field("efforts", DataType::Float64, false),
        ])
    }

    fn size(&self) -> usize {
        header_size(self.header.as_ref())
            + 16
            + self.names.iter().map(|n| n.len() + 4).sum::<usize>()
            + 8 * (self.positions.len() + self.velocities.len() + self.efforts.len())
    }

    fn check(&self) -> Result<()> {
        check_header(self.header.as_ref())
    }
}
