use std::sync::Arc;

use arrow_array::builder::{BooleanBuilder, UInt32Builder};
use arrow_array::types::UInt32Type;
use arrow_array::{ArrayRef, StructArray};
use arrow_schema::{DataType, Field, Fields};
use mosaico_core::Result;
use mosaico_core::at;
use mosaico_core::build::{Nested, StructBuilder, struct_field};
use mosaico_core::columns::{OptionalBool, Required, RequiredStruct};

use crate::types::data::geometry::{Vector2d, Vector2dBuilder, Vector2dColumns, Vector2dView};

#[derive(Debug, Clone, PartialEq)]
pub struct Roi {
    pub offset: Vector2d,
    pub height: u32,
    pub width: u32,
    pub do_rectify: Option<bool>,
}

pub(crate) struct RoiColumns {
    offset: RequiredStruct<Vector2dColumns>,
    height: Required<UInt32Type>,
    width: Required<UInt32Type>,
    do_rectify: OptionalBool,
}

impl RoiColumns {
    pub(crate) fn new(array: &StructArray, path: &str) -> Result<Self> {
        Ok(Self {
            offset: RequiredStruct::new(array, path, "offset", Vector2dColumns::new)?,
            height: Required::new(array, path, "height")?,
            width: Required::new(array, path, "width")?,
            do_rectify: OptionalBool::new(array, path, "do_rectify")?,
        })
    }
}

#[derive(Clone, Copy)]
pub struct RoiView<'a> {
    columns: &'a RoiColumns,
    row: usize,
}

impl<'a> RoiView<'a> {
    pub(crate) fn new(columns: &'a RoiColumns, row: usize) -> Self {
        Self { columns, row }
    }

    pub fn offset(&self) -> Result<Vector2dView<'a>> {
        let columns = self.columns.offset.get(self.row)?;
        Ok(Vector2dView::new(columns, self.row))
    }

    pub fn height(&self) -> Result<u32> {
        self.columns.height.get(self.row)
    }

    pub fn width(&self) -> Result<u32> {
        self.columns.width.get(self.row)
    }

    pub fn do_rectify(&self) -> Option<bool> {
        self.columns.do_rectify.get(self.row)
    }

    pub fn to_model(&self) -> Result<Roi> {
        Ok(Roi {
            offset: self.offset()?.to_model()?,
            height: self.height()?,
            width: self.width()?,
            do_rectify: self.do_rectify(),
        })
    }
}

impl Roi {
    pub(crate) fn size(&self) -> usize {
        self.offset.size() + 9
    }

    pub(crate) fn check(&self) -> Result<()> {
        at("offset", self.offset.check())
    }
}

#[derive(Default)]
pub(crate) struct RoiBuilder {
    offset: Nested<Vector2d, Vector2dBuilder>,
    height: UInt32Builder,
    width: UInt32Builder,
    do_rectify: BooleanBuilder,
}

impl StructBuilder<Roi> for RoiBuilder {
    fn fields() -> Fields {
        Fields::from(vec![
            struct_field::<Vector2d, Vector2dBuilder>("offset", false),
            Field::new("height", DataType::UInt32, false),
            Field::new("width", DataType::UInt32, false),
            Field::new("do_rectify", DataType::Boolean, true),
        ])
    }

    fn append(&mut self, value: Option<&Roi>) {
        self.offset.append(value.map(|r| &r.offset));
        self.height.append_value(value.map_or(0, |r| r.height));
        self.width.append_value(value.map_or(0, |r| r.width));
        self.do_rectify
            .append_option(value.and_then(|r| r.do_rectify));
    }

    fn finish(&mut self) -> Vec<ArrayRef> {
        vec![
            self.offset.finish(),
            Arc::new(self.height.finish()),
            Arc::new(self.width.finish()),
            Arc::new(self.do_rectify.finish()),
        ]
    }
}
