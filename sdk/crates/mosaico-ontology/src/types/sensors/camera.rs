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
use mosaico_core::{Encode, Format, Ontology, RecordBuilder, Result};

use crate::types::data::geometry::{Vector2d, Vector2dBuilder, Vector2dColumns, Vector2dView};
use crate::types::data::header::{
    Header, HeaderColumns, HeaderView, OptionalHeader, check_header, header_field, header_size,
};
use crate::types::data::roi::{Roi, RoiBuilder, RoiColumns, RoiView};

#[derive(Debug, Clone, PartialEq)]
pub struct CameraInfo {
    pub header: Option<Header>,
    pub height: u32,
    pub width: u32,
    pub distortion_model: String,
    pub distortion_parameters: Vec<f64>,
    pub intrinsic_parameters: [f64; 9],
    pub rectification_parameters: [f64; 9],
    pub projection_parameters: [f64; 12],
    pub binning: Option<Vector2d>,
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

#[derive(Clone, Copy)]
pub struct CameraInfoView<'a> {
    columns: &'a CameraInfoColumns,
    row: usize,
}

impl<'a> CameraInfoView<'a> {
    pub fn header(&self) -> Option<HeaderView<'a>> {
        let columns = self.columns.header.get(self.row)?;
        Some(HeaderView::new(columns, self.row))
    }

    pub fn height(&self) -> Result<u32> {
        self.columns.height.get(self.row)
    }

    pub fn width(&self) -> Result<u32> {
        self.columns.width.get(self.row)
    }

    pub fn distortion_model(&self) -> Result<&'a str> {
        self.columns.distortion_model.get(self.row)
    }

    pub fn distortion_parameters(&self) -> Result<&'a [f64]> {
        self.columns.distortion_parameters.get(self.row)
    }

    pub fn intrinsic_parameters(&self) -> Result<&'a [f64; 9]> {
        self.columns.intrinsic_parameters.get(self.row)
    }

    pub fn rectification_parameters(&self) -> Result<&'a [f64; 9]> {
        self.columns.rectification_parameters.get(self.row)
    }

    pub fn projection_parameters(&self) -> Result<&'a [f64; 12]> {
        self.columns.projection_parameters.get(self.row)
    }

    pub fn binning(&self) -> Option<Vector2dView<'a>> {
        let columns = self.columns.binning.get(self.row)?;
        Some(Vector2dView::new(columns, self.row))
    }

    pub fn roi(&self) -> Option<RoiView<'a>> {
        let columns = self.columns.roi.get(self.row)?;
        Some(RoiView::new(columns, self.row))
    }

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

    fn finish(&mut self) -> Vec<ArrayRef> {
        vec![
            self.header.finish(),
            Arc::new(self.height.finish()),
            Arc::new(self.width.finish()),
            Arc::new(self.distortion_model.finish()),
            Arc::new(self.distortion_parameters.finish()),
            Arc::new(self.intrinsic_parameters.finish()),
            Arc::new(self.rectification_parameters.finish()),
            Arc::new(self.projection_parameters.finish()),
            self.binning.finish(),
            self.roi.finish(),
        ]
    }
}

impl Encode for CameraInfo {
    const FORMAT: Format = Format::Default;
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
        header_size(&self.header)
            + 8
            + self.distortion_model.len()
            + 4
            + 8 * (self.distortion_parameters.len() + 30)
            + self.binning.as_ref().map_or(0, Vector2d::size)
            + self.roi.as_ref().map_or(0, Roi::size)
    }

    fn check(&self) -> Result<()> {
        check_header(&self.header)?;
        self.binning
            .as_ref()
            .map_or(Ok(()), |binning| at("binning", binning.check()))?;
        self.roi
            .as_ref()
            .map_or(Ok(()), |roi| at("roi", roi.check()))
    }
}
