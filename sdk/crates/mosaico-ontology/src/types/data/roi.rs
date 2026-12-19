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

/// A rectangular region of interest in an image, in pixels.
///
/// It matches the Python `ROI` class and defines a sub-window of an image for processing or
/// rectification, as in [`CameraInfo::roi`].
///
/// [`CameraInfo::roi`]: crate::CameraInfo::roi
#[derive(Debug, Clone, PartialEq)]
pub struct Roi {
    /// The top-left corner of the region: `x` is the leftmost pixel column and `y` the topmost
    /// pixel row.
    pub offset: Vector2d,
    /// The height of the region, in pixels.
    pub height: u32,
    /// The width of the region, in pixels.
    pub width: u32,
    /// Whether a sub-window is captured and requires rectification, or `None` if not set.
    ///
    /// It is typically `false` when the full image is captured, so the region is not used, and
    /// `true` when a sub-window is captured. Treat `None` as `false`: reads return it as `None`,
    /// unchanged.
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

/// A read-only view of one [`Roi`] inside an Arrow record batch.
///
/// The view reads the values in place, without copying them; [`to_model`](Self::to_model)
/// copies them into an owned [`Roi`]. Get one from [`CameraInfoView::roi`].
///
/// Column types, and the presence of required columns, are checked once per record batch when
/// the batch is read, so the accessors fail only on the values of this row. They return an
/// error of kind [`ErrorKind::Schema`] when the offset, the height or the width is null;
/// [`do_rectify`](Self::do_rectify) returns `None` when the flag is null or its column is
/// missing. [`to_model`](Self::to_model) fails on the same errors, including those of the
/// offset view.
///
/// [`CameraInfoView::roi`]: crate::CameraInfoView::roi
/// [`ErrorKind::Schema`]: mosaico_core::ErrorKind::Schema
#[derive(Clone, Copy)]
pub struct RoiView<'a> {
    columns: &'a RoiColumns,
    row: usize,
}

impl<'a> RoiView<'a> {
    pub(crate) fn new(columns: &'a RoiColumns, row: usize) -> Self {
        Self { columns, row }
    }

    /// Returns the top-left corner of the region.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the offset is null in
    /// this row.
    pub fn offset(&self) -> Result<Vector2dView<'a>> {
        let columns = self.columns.offset.get(self.row)?;
        Ok(Vector2dView::new(columns, self.row))
    }

    /// Returns the height of the region, in pixels.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the height is null in
    /// this row.
    pub fn height(&self) -> Result<u32> {
        self.columns.height.get(self.row)
    }

    /// Returns the width of the region, in pixels.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the width is null in
    /// this row.
    pub fn width(&self) -> Result<u32> {
        self.columns.width.get(self.row)
    }

    /// Returns whether the region requires rectification, or `None` if it is not set.
    #[must_use]
    pub fn do_rectify(&self) -> Option<bool> {
        self.columns.do_rectify.get(self.row)
    }

    /// Copies the region into an owned [`Roi`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if a required value is
    /// null in this row or a list holds a null item.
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
    pub(crate) fn size(value: Option<&Self>) -> usize {
        9 + Vector2d::size(value.map(|roi| &roi.offset))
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
