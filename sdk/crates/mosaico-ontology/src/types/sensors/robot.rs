use std::sync::Arc;

use arrow_array::builder::{Float64Builder, ListBuilder, StringBuilder};
use arrow_array::types::Float64Type;
use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_schema::{DataType, Fields};
use mosaico_core::build::{append_list, list_field};
use mosaico_core::columns::{OptionalStruct, RequiredList, RequiredStringList};
use mosaico_core::{Encode, Format, Ontology, RecordBuilder, Result};

use crate::types::data::header::{
    Header, HeaderColumns, HeaderView, OptionalHeader, check_header, header_field, header_size,
};

#[derive(Debug, Clone, PartialEq)]
pub struct RobotJoint {
    pub header: Option<Header>,
    pub names: Vec<String>,
    pub positions: Vec<f64>,
    pub velocities: Vec<f64>,
    pub efforts: Vec<f64>,
}

pub struct RobotJointColumns {
    header: OptionalStruct<HeaderColumns>,
    names: RequiredStringList,
    positions: RequiredList<Float64Type>,
    velocities: RequiredList<Float64Type>,
    efforts: RequiredList<Float64Type>,
}

#[derive(Clone, Copy)]
pub struct RobotJointView<'a> {
    columns: &'a RobotJointColumns,
    row: usize,
}

impl<'a> RobotJointView<'a> {
    pub fn header(&self) -> Option<HeaderView<'a>> {
        let columns = self.columns.header.get(self.row)?;
        Some(HeaderView::new(columns, self.row))
    }

    pub fn names(&self) -> Result<impl ExactSizeIterator<Item = &'a str> + Clone + 'a> {
        self.columns.names.get(self.row)
    }

    pub fn positions(&self) -> Result<&'a [f64]> {
        self.columns.positions.get(self.row)
    }

    pub fn velocities(&self) -> Result<&'a [f64]> {
        self.columns.velocities.get(self.row)
    }

    pub fn efforts(&self) -> Result<&'a [f64]> {
        self.columns.efforts.get(self.row)
    }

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

    fn finish(&mut self) -> Vec<ArrayRef> {
        vec![
            self.header.finish(),
            Arc::new(self.names.finish()),
            Arc::new(self.positions.finish()),
            Arc::new(self.velocities.finish()),
            Arc::new(self.efforts.finish()),
        ]
    }
}

impl Encode for RobotJoint {
    const FORMAT: Format = Format::Default;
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
        header_size(&self.header)
            + 16
            + self.names.iter().map(|n| n.len() + 4).sum::<usize>()
            + 8 * (self.positions.len() + self.velocities.len() + self.efforts.len())
    }

    fn check(&self) -> Result<()> {
        check_header(&self.header)
    }
}
