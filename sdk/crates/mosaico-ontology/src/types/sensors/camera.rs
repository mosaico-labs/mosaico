use std::sync::Arc;

use arrow_array::builder::{
    FixedSizeListBuilder, Float64Builder, ListBuilder, StringBuilder, UInt32Builder,
};
use arrow_array::types::{Float64Type, UInt32Type};
use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Fields};
use mosaico_core::at;
use mosaico_core::build::{
    Nested, append_fixed_list, append_list, fixed_list_field, list_field, struct_field,
};
use mosaico_core::columns::{
    OptionalStruct, Required, RequiredFixedList, RequiredList, RequiredString,
};
use mosaico_core::{Decode, Encode, Ontology, RecordBuilder, Result};

use crate::types::data::geometry::{Vector2d, Vector2dBuilder, Vector2dColumns, Vector2dView};
use crate::types::data::header::{
    Header, HeaderColumns, HeaderView, OptionalHeader, check_header, header_field, header_size,
};
use crate::types::data::roi::{Roi, RoiBuilder, RoiColumns, RoiView};

/// The calibration of a camera, needed to interpret its images geometrically.
///
/// It mirrors ROS `sensor_msgs/msg/CameraInfo`: the image size, the lens distortion and the
/// intrinsic, rectification and projection matrices, with which a pipeline can rectify
/// distorted images or project 3D points onto the image plane. Reads give a
/// [`CameraInfoView`] of each row. It matches the Python class of the same name, and its
/// topics have the ontology tag `CameraInfo`.
#[derive(Debug, Clone, PartialEq)]
pub struct CameraInfo {
    /// Optional metadata of the calibration: timestamp, reference frame and sample counter.
    pub header: Option<Header>,
    /// The height of the image the camera was calibrated with, in pixels.
    pub height: u32,
    /// The width of the image the camera was calibrated with, in pixels.
    pub width: u32,
    /// The name of the lens distortion model, such as `plumb_bob` or `rational_polynomial`.
    pub distortion_model: String,
    /// The distortion coefficients (k1, k2, t1, t2, k3, ...); how many depends on the model.
    pub distortion_parameters: Vec<f64>,
    /// The 3x3 intrinsic matrix K, flattened row-major. It projects 3D points in the camera
    /// frame to 2D pixel coordinates.
    pub intrinsic_parameters: [f64; 9],
    /// The 3x3 rectification matrix R, flattened row-major. Stereo cameras use it to align
    /// the two image planes.
    pub rectification_parameters: [f64; 9],
    /// The 3x4 projection matrix P, flattened row-major. It projects 3D points to pixel
    /// coordinates of the rectified image.
    pub projection_parameters: [f64; 12],
    /// The hardware binning factor along x and y. `None` means no binning, as (0, 0) does.
    pub binning: Option<Vector2d>,
    /// The region of interest, when the image is a crop of the full resolution.
    pub roi: Option<Roi>,
}

pub struct CameraInfoColumns {
    header: OptionalStruct<HeaderColumns>,
    height: Required<UInt32Type>,
    width: Required<UInt32Type>,
    distortion_model: RequiredString,
    distortion_parameters: RequiredList<Float64Type>,
    intrinsic_parameters: RequiredFixedList<Float64Type, 9>,
    rectification_parameters: RequiredFixedList<Float64Type, 9>,
    projection_parameters: RequiredFixedList<Float64Type, 12>,
    binning: OptionalStruct<Vector2dColumns>,
    roi: OptionalStruct<RoiColumns>,
}

/// A view of one [`CameraInfo`] row of an Arrow record batch, read in place without
/// copying.
///
/// Data streamers give one per message, such as the `data` of each
/// [`mosaico_core::Message`] of a [`mosaico_core::TopicDataStreamer`].
/// [`to_model`](Self::to_model) copies the row into an owned [`CameraInfo`].
///
/// The names and types of the columns are checked once per batch, before any view is made,
/// including the sizes of the three matrices. The accessors that return [`Result`] then fail
/// only on the values of this row, with
/// [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema): when a required field is null,
/// or when a list of parameters holds a null item. Those that return [`Option`] give `None`
/// when the field is null or the batch has no such column.
#[derive(Clone, Copy)]
pub struct CameraInfoView<'a> {
    columns: &'a CameraInfoColumns,
    row: usize,
}

impl<'a> CameraInfoView<'a> {
    /// Returns the header, or `None` if the row has none.
    #[must_use]
    pub fn header(&self) -> Option<HeaderView<'a>> {
        let columns = self.columns.header.get(self.row)?;
        Some(HeaderView::new(columns, self.row))
    }

    /// Returns the height of the calibration image, in pixels.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the height is null in
    /// this row.
    pub fn height(&self) -> Result<u32> {
        self.columns.height.get(self.row)
    }

    /// Returns the width of the calibration image, in pixels.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the width is null in
    /// this row.
    pub fn width(&self) -> Result<u32> {
        self.columns.width.get(self.row)
    }

    /// Returns the name of the lens distortion model.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the name of the
    /// distortion model is null in this row.
    pub fn distortion_model(&self) -> Result<&'a str> {
        self.columns.distortion_model.get(self.row)
    }

    /// Returns the distortion coefficients.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the list of distortion
    /// coefficients is null in this row or holds a null item.
    pub fn distortion_parameters(&self) -> Result<&'a [f64]> {
        self.columns.distortion_parameters.get(self.row)
    }

    /// Returns the 3x3 intrinsic matrix K, flattened row-major.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the intrinsic matrix is
    /// null in this row or holds a null item.
    pub fn intrinsic_parameters(&self) -> Result<&'a [f64; 9]> {
        self.columns.intrinsic_parameters.get(self.row)
    }

    /// Returns the 3x3 rectification matrix R, flattened row-major.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the rectification
    /// matrix is null in this row or holds a null item.
    pub fn rectification_parameters(&self) -> Result<&'a [f64; 9]> {
        self.columns.rectification_parameters.get(self.row)
    }

    /// Returns the 3x4 projection matrix P, flattened row-major.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the projection matrix
    /// is null in this row or holds a null item.
    pub fn projection_parameters(&self) -> Result<&'a [f64; 12]> {
        self.columns.projection_parameters.get(self.row)
    }

    /// Returns the hardware binning factor, or `None` if the row has none.
    #[must_use]
    pub fn binning(&self) -> Option<Vector2dView<'a>> {
        let columns = self.columns.binning.get(self.row)?;
        Some(Vector2dView::new(columns, self.row))
    }

    /// Returns the region of interest, or `None` if the row has none.
    #[must_use]
    pub fn roi(&self) -> Option<RoiView<'a>> {
        let columns = self.columns.roi.get(self.row)?;
        Some(RoiView::new(columns, self.row))
    }

    /// Copies the row into an owned [`CameraInfo`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if a required value is
    /// null in this row or a list holds a null item.
    pub fn to_model(&self) -> Result<CameraInfo> {
        Ok(CameraInfo {
            header: self.header().map(|h| h.to_model()).transpose()?,
            height: self.height()?,
            width: self.width()?,
            distortion_model: self.distortion_model()?.to_owned(),
            distortion_parameters: self.distortion_parameters()?.to_vec(),
            intrinsic_parameters: *self.intrinsic_parameters()?,
            rectification_parameters: *self.rectification_parameters()?,
            projection_parameters: *self.projection_parameters()?,
            binning: self.binning().map(|b| b.to_model()).transpose()?,
            roi: self.roi().map(|r| r.to_model()).transpose()?,
        })
    }
}

impl Ontology for CameraInfo {
    const TAG: &'static str = "CameraInfo";
}

impl Decode for CameraInfo {
    type Columns = CameraInfoColumns;
    type View<'a> = CameraInfoView<'a>;

    fn columns(batch: &RecordBatch) -> Result<CameraInfoColumns> {
        let array = StructArray::from(batch.clone());
        Ok(CameraInfoColumns {
            header: OptionalStruct::new(&array, "", "header", HeaderColumns::new)?,
            height: Required::new(&array, "", "height")?,
            width: Required::new(&array, "", "width")?,
            distortion_model: RequiredString::new(&array, "", "distortion_model")?,
            distortion_parameters: RequiredList::new(&array, "", "distortion_parameters")?,
            intrinsic_parameters: RequiredFixedList::new(&array, "", "intrinsic_parameters")?,
            rectification_parameters: RequiredFixedList::new(
                &array,
                "",
                "rectification_parameters",
            )?,
            projection_parameters: RequiredFixedList::new(&array, "", "projection_parameters")?,
            binning: OptionalStruct::new(&array, "", "binning", Vector2dColumns::new)?,
            roi: OptionalStruct::new(&array, "", "roi", RoiColumns::new)?,
        })
    }

    fn view(columns: &CameraInfoColumns, row: usize) -> CameraInfoView<'_> {
        CameraInfoView { columns, row }
    }

    fn from_view(view: &CameraInfoView<'_>) -> Result<CameraInfo> {
        view.to_model()
    }
}

/// Collects [`CameraInfo`] values into the Arrow columns of a record batch.
///
/// It is the [`RecordBuilder`] of [`CameraInfo`]: a
/// [`TopicDataWriter`](mosaico_core::TopicDataWriter) uses it to turn pushed values into record
/// batches, so most code never needs it. [`append`](RecordBuilder::append) adds one value, and
/// [`finish`](RecordBuilder::finish) returns the name and the column of each field of
/// [`Encode::fields`], and leaves the builder empty. The builder does not check the values:
/// call [`Encode::check`] first, as
/// [`TopicDataWriter::push`](mosaico_core::TopicDataWriter::push) does.
pub struct CameraInfoBuilder {
    header: OptionalHeader,
    height: UInt32Builder,
    width: UInt32Builder,
    distortion_model: StringBuilder,
    distortion_parameters: ListBuilder<Float64Builder>,
    intrinsic_parameters: FixedSizeListBuilder<Float64Builder>,
    rectification_parameters: FixedSizeListBuilder<Float64Builder>,
    projection_parameters: FixedSizeListBuilder<Float64Builder>,
    binning: Nested<Vector2d, Vector2dBuilder>,
    roi: Nested<Roi, RoiBuilder>,
}

impl Default for CameraInfoBuilder {
    fn default() -> Self {
        Self {
            header: OptionalHeader::default(),
            height: UInt32Builder::new(),
            width: UInt32Builder::new(),
            distortion_model: StringBuilder::new(),
            distortion_parameters: ListBuilder::new(Float64Builder::new()),
            intrinsic_parameters: FixedSizeListBuilder::new(Float64Builder::new(), 9),
            rectification_parameters: FixedSizeListBuilder::new(Float64Builder::new(), 9),
            projection_parameters: FixedSizeListBuilder::new(Float64Builder::new(), 12),
            binning: Nested::default(),
            roi: Nested::default(),
        }
    }
}

impl RecordBuilder<CameraInfo> for CameraInfoBuilder {
    fn append(&mut self, value: &CameraInfo) {
        self.header.append(value.header.as_ref());
        self.height.append_value(value.height);
        self.width.append_value(value.width);
        self.distortion_model.append_value(&value.distortion_model);
        append_list(
            &mut self.distortion_parameters,
            Some(&value.distortion_parameters),
        );
        append_fixed_list(&mut self.intrinsic_parameters, &value.intrinsic_parameters);
        append_fixed_list(
            &mut self.rectification_parameters,
            &value.rectification_parameters,
        );
        append_fixed_list(
            &mut self.projection_parameters,
            &value.projection_parameters,
        );
        self.binning.append(value.binning.as_ref());
        self.roi.append(value.roi.as_ref());
    }

    fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
        vec![
            ("header", self.header.finish()),
            ("height", Arc::new(self.height.finish())),
            ("width", Arc::new(self.width.finish())),
            ("distortion_model", Arc::new(self.distortion_model.finish())),
            (
                "distortion_parameters",
                Arc::new(self.distortion_parameters.finish()),
            ),
            (
                "intrinsic_parameters",
                Arc::new(self.intrinsic_parameters.finish()),
            ),
            (
                "rectification_parameters",
                Arc::new(self.rectification_parameters.finish()),
            ),
            (
                "projection_parameters",
                Arc::new(self.projection_parameters.finish()),
            ),
            ("binning", self.binning.finish()),
            ("roi", self.roi.finish()),
        ]
    }
}

impl Encode for CameraInfo {
    type Builder = CameraInfoBuilder;

    fn fields() -> Fields {
        Fields::from(vec![
            header_field(),
            Field::new("height", DataType::UInt32, false),
            Field::new("width", DataType::UInt32, false),
            Field::new("distortion_model", DataType::Utf8, false),
            list_field("distortion_parameters", DataType::Float64, false),
            fixed_list_field("intrinsic_parameters", DataType::Float64, 9),
            fixed_list_field("rectification_parameters", DataType::Float64, 9),
            fixed_list_field("projection_parameters", DataType::Float64, 12),
            struct_field::<Vector2d, Vector2dBuilder>("binning", true),
            struct_field::<Roi, RoiBuilder>("roi", true),
        ])
    }

    fn size(&self) -> usize {
        header_size(self.header.as_ref())
            + 16
            + self.distortion_model.len()
            + 8 * (self.distortion_parameters.len() + 30)
            + Vector2d::size(self.binning.as_ref())
            + Roi::size(self.roi.as_ref())
    }

    fn check(&self) -> Result<()> {
        check_header(self.header.as_ref())?;
        self.binning
            .as_ref()
            .map_or(Ok(()), |binning| at("binning", binning.check()))?;
        self.roi
            .as_ref()
            .map_or(Ok(()), |roi| at("roi", roi.check()))
    }
}
