use std::sync::Arc;

use arrow_array::builder::{Float64Builder, Int16Builder, ListBuilder, StringBuilder};
use arrow_array::types::{Float64Type, Int16Type};
use arrow_array::{ArrayRef, StructArray};
use arrow_schema::{DataType, Field, Fields};
use mosaico_core::Result;
use mosaico_core::at;
use mosaico_core::build::{Nested, StructBuilder, append_list, list_field, struct_field};
use mosaico_core::columns::{
    Optional, OptionalF64List, OptionalString, OptionalStruct, Required, RequiredStruct,
};

use crate::types::data::header::{
    Header, HeaderColumns, HeaderView, OptionalHeader, check_header, header_field, header_size,
};

#[derive(Debug, Clone, PartialEq)]
pub struct Vector3d {
    pub x: f64,
    pub y: f64,
    pub z: f64,
    pub covariance: Option<Vec<f64>>,
    pub covariance_type: Option<i16>,
    pub header: Option<Header>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Quaternion {
    pub x: f64,
    pub y: f64,
    pub z: f64,
    pub w: f64,
    pub covariance: Option<Vec<f64>>,
    pub covariance_type: Option<i16>,
    pub header: Option<Header>,
}

impl Vector3d {
    pub fn new(x: f64, y: f64, z: f64) -> Self {
        Self {
            x,
            y,
            z,
            covariance: None,
            covariance_type: None,
            header: None,
        }
    }
}

impl Quaternion {
    pub fn new(x: f64, y: f64, z: f64, w: f64) -> Self {
        Self {
            x,
            y,
            z,
            w,
            covariance: None,
            covariance_type: None,
            header: None,
        }
    }
}

pub(crate) struct Extras {
    covariance: OptionalF64List,
    covariance_type: Optional<Int16Type>,
    header: OptionalStruct<HeaderColumns>,
}

impl Extras {
    pub(crate) fn new(array: &StructArray, path: &str) -> Result<Self> {
        Ok(Self {
            covariance: OptionalF64List::new(array, path, "covariance")?,
            covariance_type: Optional::new(array, path, "covariance_type")?,
            header: OptionalStruct::new(array, path, "header", HeaderColumns::new)?,
        })
    }

    pub(crate) fn covariance(&self, row: usize) -> Result<Option<&[f64]>> {
        self.covariance.get(row)
    }

    pub(crate) fn covariance_type(&self, row: usize) -> Option<i16> {
        self.covariance_type.get(row)
    }

    pub(crate) fn header(&self, row: usize) -> Option<HeaderView<'_>> {
        let columns = self.header.get(row)?;
        Some(HeaderView::new(columns, row))
    }
}

pub(crate) struct Vector3dColumns {
    x: Required<Float64Type>,
    y: Required<Float64Type>,
    z: Required<Float64Type>,
    extras: Extras,
}

impl Vector3dColumns {
    pub(crate) fn new(array: &StructArray, path: &str) -> Result<Self> {
        Ok(Self {
            x: Required::new(array, path, "x")?,
            y: Required::new(array, path, "y")?,
            z: Required::new(array, path, "z")?,
            extras: Extras::new(array, path)?,
        })
    }
}

pub(crate) struct QuaternionColumns {
    x: Required<Float64Type>,
    y: Required<Float64Type>,
    z: Required<Float64Type>,
    w: Required<Float64Type>,
    extras: Extras,
}

impl QuaternionColumns {
    pub(crate) fn new(array: &StructArray, path: &str) -> Result<Self> {
        Ok(Self {
            x: Required::new(array, path, "x")?,
            y: Required::new(array, path, "y")?,
            z: Required::new(array, path, "z")?,
            w: Required::new(array, path, "w")?,
            extras: Extras::new(array, path)?,
        })
    }
}

#[derive(Clone, Copy)]
pub struct Vector3dView<'a> {
    columns: &'a Vector3dColumns,
    row: usize,
}

impl<'a> Vector3dView<'a> {
    pub(crate) fn new(columns: &'a Vector3dColumns, row: usize) -> Self {
        Self { columns, row }
    }

    pub fn x(&self) -> Result<f64> {
        self.columns.x.get(self.row)
    }

    pub fn y(&self) -> Result<f64> {
        self.columns.y.get(self.row)
    }

    pub fn z(&self) -> Result<f64> {
        self.columns.z.get(self.row)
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

    pub fn to_model(&self) -> Result<Vector3d> {
        Ok(Vector3d {
            x: self.x()?,
            y: self.y()?,
            z: self.z()?,
            covariance: self.covariance()?.map(<[f64]>::to_vec),
            covariance_type: self.covariance_type(),
            header: self.header().map(|h| h.to_model()).transpose()?,
        })
    }
}

#[derive(Clone, Copy)]
pub struct QuaternionView<'a> {
    columns: &'a QuaternionColumns,
    row: usize,
}

impl<'a> QuaternionView<'a> {
    pub(crate) fn new(columns: &'a QuaternionColumns, row: usize) -> Self {
        Self { columns, row }
    }

    pub fn x(&self) -> Result<f64> {
        self.columns.x.get(self.row)
    }

    pub fn y(&self) -> Result<f64> {
        self.columns.y.get(self.row)
    }

    pub fn z(&self) -> Result<f64> {
        self.columns.z.get(self.row)
    }

    pub fn w(&self) -> Result<f64> {
        self.columns.w.get(self.row)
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

    pub fn to_model(&self) -> Result<Quaternion> {
        Ok(Quaternion {
            x: self.x()?,
            y: self.y()?,
            z: self.z()?,
            w: self.w()?,
            covariance: self.covariance()?.map(<[f64]>::to_vec),
            covariance_type: self.covariance_type(),
            header: self.header().map(|h| h.to_model()).transpose()?,
        })
    }
}

pub(crate) const COMPONENT_BYTES: usize = 8;

pub(crate) fn extras_size(covariance: &Option<Vec<f64>>, header: &Option<Header>) -> usize {
    2 + covariance
        .as_ref()
        .map_or(0, |c| c.len() * COMPONENT_BYTES + 4)
        + header_size(header)
}

impl Vector3d {
    pub(crate) fn size(&self) -> usize {
        3 * COMPONENT_BYTES + extras_size(&self.covariance, &self.header)
    }

    pub(crate) fn check(&self) -> Result<()> {
        check_header(&self.header)
    }
}

impl Quaternion {
    pub(crate) fn size(&self) -> usize {
        4 * COMPONENT_BYTES + extras_size(&self.covariance, &self.header)
    }

    pub(crate) fn check(&self) -> Result<()> {
        check_header(&self.header)
    }
}

#[derive(Default)]
pub(crate) struct ExtrasBuilder {
    header: OptionalHeader,
    covariance: ListBuilder<Float64Builder>,
    covariance_type: Int16Builder,
}

impl ExtrasBuilder {
    pub(crate) fn fields() -> Vec<Field> {
        vec![
            header_field(),
            list_field("covariance", DataType::Float64, true),
            Field::new("covariance_type", DataType::Int16, true),
        ]
    }

    pub(crate) fn append(
        &mut self,
        header: Option<&Header>,
        covariance: Option<&[f64]>,
        covariance_type: Option<i16>,
    ) {
        self.header.append(header);
        append_list(&mut self.covariance, covariance);
        self.covariance_type.append_option(covariance_type);
    }

    pub(crate) fn finish(&mut self) -> Vec<ArrayRef> {
        vec![
            self.header.finish(),
            Arc::new(self.covariance.finish()),
            Arc::new(self.covariance_type.finish()),
        ]
    }
}

fn component_fields(names: &[&str]) -> impl Iterator<Item = Field> {
    names
        .iter()
        .map(|name| Field::new(*name, DataType::Float64, true))
}

#[derive(Default)]
pub(crate) struct Vector3dBuilder {
    extras: ExtrasBuilder,
    x: Float64Builder,
    y: Float64Builder,
    z: Float64Builder,
}

impl StructBuilder<Vector3d> for Vector3dBuilder {
    fn fields() -> Fields {
        let mut fields = ExtrasBuilder::fields();
        fields.extend(component_fields(&["x", "y", "z"]));
        Fields::from(fields)
    }

    fn append(&mut self, value: Option<&Vector3d>) {
        self.extras.append(
            value.and_then(|v| v.header.as_ref()),
            value.and_then(|v| v.covariance.as_deref()),
            value.and_then(|v| v.covariance_type),
        );
        self.x.append_value(value.map_or(0.0, |v| v.x));
        self.y.append_value(value.map_or(0.0, |v| v.y));
        self.z.append_value(value.map_or(0.0, |v| v.z));
    }

    fn finish(&mut self) -> Vec<ArrayRef> {
        let mut columns = self.extras.finish();
        columns.push(Arc::new(self.x.finish()));
        columns.push(Arc::new(self.y.finish()));
        columns.push(Arc::new(self.z.finish()));
        columns
    }
}

#[derive(Default)]
pub(crate) struct QuaternionBuilder {
    extras: ExtrasBuilder,
    x: Float64Builder,
    y: Float64Builder,
    z: Float64Builder,
    w: Float64Builder,
}

impl StructBuilder<Quaternion> for QuaternionBuilder {
    fn fields() -> Fields {
        let mut fields = ExtrasBuilder::fields();
        fields.extend(component_fields(&["x", "y", "z", "w"]));
        Fields::from(fields)
    }

    fn append(&mut self, value: Option<&Quaternion>) {
        self.extras.append(
            value.and_then(|q| q.header.as_ref()),
            value.and_then(|q| q.covariance.as_deref()),
            value.and_then(|q| q.covariance_type),
        );
        self.x.append_value(value.map_or(0.0, |q| q.x));
        self.y.append_value(value.map_or(0.0, |q| q.y));
        self.z.append_value(value.map_or(0.0, |q| q.z));
        self.w.append_value(value.map_or(0.0, |q| q.w));
    }

    fn finish(&mut self) -> Vec<ArrayRef> {
        let mut columns = self.extras.finish();
        columns.push(Arc::new(self.x.finish()));
        columns.push(Arc::new(self.y.finish()));
        columns.push(Arc::new(self.z.finish()));
        columns.push(Arc::new(self.w.finish()));
        columns
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Vector2d {
    pub x: f64,
    pub y: f64,
    pub covariance: Option<Vec<f64>>,
    pub covariance_type: Option<i16>,
    pub header: Option<Header>,
}

impl Vector2d {
    pub fn new(x: f64, y: f64) -> Self {
        Self {
            x,
            y,
            covariance: None,
            covariance_type: None,
            header: None,
        }
    }
}

pub type Point3d = Vector3d;
pub type Point3dView<'a> = Vector3dView<'a>;

pub(crate) struct Vector2dColumns {
    x: Required<Float64Type>,
    y: Required<Float64Type>,
    extras: Extras,
}

impl Vector2dColumns {
    pub(crate) fn new(array: &StructArray, path: &str) -> Result<Self> {
        Ok(Self {
            x: Required::new(array, path, "x")?,
            y: Required::new(array, path, "y")?,
            extras: Extras::new(array, path)?,
        })
    }
}

#[derive(Clone, Copy)]
pub struct Vector2dView<'a> {
    columns: &'a Vector2dColumns,
    row: usize,
}

impl<'a> Vector2dView<'a> {
    pub(crate) fn new(columns: &'a Vector2dColumns, row: usize) -> Self {
        Self { columns, row }
    }

    pub fn x(&self) -> Result<f64> {
        self.columns.x.get(self.row)
    }

    pub fn y(&self) -> Result<f64> {
        self.columns.y.get(self.row)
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

    pub fn to_model(&self) -> Result<Vector2d> {
        Ok(Vector2d {
            x: self.x()?,
            y: self.y()?,
            covariance: self.covariance()?.map(<[f64]>::to_vec),
            covariance_type: self.covariance_type(),
            header: self.header().map(|h| h.to_model()).transpose()?,
        })
    }
}

impl Vector2d {
    pub(crate) fn size(&self) -> usize {
        2 * COMPONENT_BYTES + extras_size(&self.covariance, &self.header)
    }

    pub(crate) fn check(&self) -> Result<()> {
        check_header(&self.header)
    }
}

#[derive(Default)]
pub(crate) struct Vector2dBuilder {
    extras: ExtrasBuilder,
    x: Float64Builder,
    y: Float64Builder,
}

impl StructBuilder<Vector2d> for Vector2dBuilder {
    fn fields() -> Fields {
        let mut fields = ExtrasBuilder::fields();
        fields.extend(component_fields(&["x", "y"]));
        Fields::from(fields)
    }

    fn append(&mut self, value: Option<&Vector2d>) {
        self.extras.append(
            value.and_then(|v| v.header.as_ref()),
            value.and_then(|v| v.covariance.as_deref()),
            value.and_then(|v| v.covariance_type),
        );
        self.x.append_value(value.map_or(0.0, |v| v.x));
        self.y.append_value(value.map_or(0.0, |v| v.y));
    }

    fn finish(&mut self) -> Vec<ArrayRef> {
        let mut columns = self.extras.finish();
        columns.push(Arc::new(self.x.finish()));
        columns.push(Arc::new(self.y.finish()));
        columns
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Transform {
    pub translation: Vector3d,
    pub rotation: Quaternion,
    pub target_frame_id: Option<String>,
    pub covariance: Option<Vec<f64>>,
    pub covariance_type: Option<i16>,
    pub header: Option<Header>,
}

pub(crate) struct TransformColumns {
    translation: RequiredStruct<Vector3dColumns>,
    rotation: RequiredStruct<QuaternionColumns>,
    target_frame_id: OptionalString,
    extras: Extras,
}

impl TransformColumns {
    pub(crate) fn new(array: &StructArray, path: &str) -> Result<Self> {
        Ok(Self {
            translation: RequiredStruct::new(array, path, "translation", Vector3dColumns::new)?,
            rotation: RequiredStruct::new(array, path, "rotation", QuaternionColumns::new)?,
            target_frame_id: OptionalString::new(array, path, "target_frame_id")?,
            extras: Extras::new(array, path)?,
        })
    }
}

#[derive(Clone, Copy)]
pub struct TransformView<'a> {
    columns: &'a TransformColumns,
    row: usize,
}

impl<'a> TransformView<'a> {
    pub(crate) fn new(columns: &'a TransformColumns, row: usize) -> Self {
        Self { columns, row }
    }

    pub fn translation(&self) -> Result<Vector3dView<'a>> {
        let columns = self.columns.translation.get(self.row)?;
        Ok(Vector3dView::new(columns, self.row))
    }

    pub fn rotation(&self) -> Result<QuaternionView<'a>> {
        let columns = self.columns.rotation.get(self.row)?;
        Ok(QuaternionView::new(columns, self.row))
    }

    pub fn target_frame_id(&self) -> Option<&'a str> {
        self.columns.target_frame_id.get(self.row)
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

    pub fn to_model(&self) -> Result<Transform> {
        Ok(Transform {
            translation: self.translation()?.to_model()?,
            rotation: self.rotation()?.to_model()?,
            target_frame_id: self.target_frame_id().map(str::to_owned),
            covariance: self.covariance()?.map(<[f64]>::to_vec),
            covariance_type: self.covariance_type(),
            header: self.header().map(|h| h.to_model()).transpose()?,
        })
    }
}

impl Transform {
    pub(crate) fn size(&self) -> usize {
        self.translation.size()
            + self.rotation.size()
            + self.target_frame_id.as_ref().map_or(0, String::len)
            + extras_size(&self.covariance, &self.header)
    }

    pub(crate) fn check(&self) -> Result<()> {
        at("translation", self.translation.check())?;
        at("rotation", self.rotation.check())?;
        check_header(&self.header)
    }
}

#[derive(Default)]
pub(crate) struct TransformBuilder {
    extras: ExtrasBuilder,
    translation: Nested<Vector3d, Vector3dBuilder>,
    rotation: Nested<Quaternion, QuaternionBuilder>,
    target_frame_id: StringBuilder,
}

impl StructBuilder<Transform> for TransformBuilder {
    fn fields() -> Fields {
        let mut fields = ExtrasBuilder::fields();
        fields.extend([
            struct_field::<Vector3d, Vector3dBuilder>("translation", false),
            struct_field::<Quaternion, QuaternionBuilder>("rotation", false),
            Field::new("target_frame_id", DataType::Utf8, true),
        ]);
        Fields::from(fields)
    }

    fn append(&mut self, value: Option<&Transform>) {
        self.extras.append(
            value.and_then(|t| t.header.as_ref()),
            value.and_then(|t| t.covariance.as_deref()),
            value.and_then(|t| t.covariance_type),
        );
        self.translation.append(value.map(|t| &t.translation));
        self.rotation.append(value.map(|t| &t.rotation));
        self.target_frame_id
            .append_option(value.and_then(|t| t.target_frame_id.as_deref()));
    }

    fn finish(&mut self) -> Vec<ArrayRef> {
        let mut columns = self.extras.finish();
        columns.push(self.translation.finish());
        columns.push(self.rotation.finish());
        columns.push(Arc::new(self.target_frame_id.finish()));
        columns
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Pose {
    pub position: Point3d,
    pub orientation: Quaternion,
    pub covariance: Option<Vec<f64>>,
    pub covariance_type: Option<i16>,
    pub header: Option<Header>,
}

pub(crate) struct PoseColumns {
    position: RequiredStruct<Vector3dColumns>,
    orientation: RequiredStruct<QuaternionColumns>,
    extras: Extras,
}

impl PoseColumns {
    pub(crate) fn new(array: &StructArray, path: &str) -> Result<Self> {
        Ok(Self {
            position: RequiredStruct::new(array, path, "position", Vector3dColumns::new)?,
            orientation: RequiredStruct::new(array, path, "orientation", QuaternionColumns::new)?,
            extras: Extras::new(array, path)?,
        })
    }
}

#[derive(Clone, Copy)]
pub struct PoseView<'a> {
    columns: &'a PoseColumns,
    row: usize,
}

impl<'a> PoseView<'a> {
    pub(crate) fn new(columns: &'a PoseColumns, row: usize) -> Self {
        Self { columns, row }
    }

    pub fn position(&self) -> Result<Point3dView<'a>> {
        let columns = self.columns.position.get(self.row)?;
        Ok(Vector3dView::new(columns, self.row))
    }

    pub fn orientation(&self) -> Result<QuaternionView<'a>> {
        let columns = self.columns.orientation.get(self.row)?;
        Ok(QuaternionView::new(columns, self.row))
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

    pub fn to_model(&self) -> Result<Pose> {
        Ok(Pose {
            position: self.position()?.to_model()?,
            orientation: self.orientation()?.to_model()?,
            covariance: self.covariance()?.map(<[f64]>::to_vec),
            covariance_type: self.covariance_type(),
            header: self.header().map(|h| h.to_model()).transpose()?,
        })
    }
}

impl Pose {
    pub(crate) fn size(&self) -> usize {
        self.position.size() + self.orientation.size() + extras_size(&self.covariance, &self.header)
    }

    pub(crate) fn check(&self) -> Result<()> {
        at("position", self.position.check())?;
        at("orientation", self.orientation.check())?;
        check_header(&self.header)
    }
}

#[derive(Default)]
pub(crate) struct PoseBuilder {
    extras: ExtrasBuilder,
    position: Nested<Vector3d, Vector3dBuilder>,
    orientation: Nested<Quaternion, QuaternionBuilder>,
}

impl StructBuilder<Pose> for PoseBuilder {
    fn fields() -> Fields {
        let mut fields = ExtrasBuilder::fields();
        fields.extend([
            struct_field::<Vector3d, Vector3dBuilder>("position", false),
            struct_field::<Quaternion, QuaternionBuilder>("orientation", false),
        ]);
        Fields::from(fields)
    }

    fn append(&mut self, value: Option<&Pose>) {
        self.extras.append(
            value.and_then(|p| p.header.as_ref()),
            value.and_then(|p| p.covariance.as_deref()),
            value.and_then(|p| p.covariance_type),
        );
        self.position.append(value.map(|p| &p.position));
        self.orientation.append(value.map(|p| &p.orientation));
    }

    fn finish(&mut self) -> Vec<ArrayRef> {
        let mut columns = self.extras.finish();
        columns.push(self.position.finish());
        columns.push(self.orientation.finish());
        columns
    }
}
