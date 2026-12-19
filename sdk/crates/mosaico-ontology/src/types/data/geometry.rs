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

/// A 3D vector, with optional covariance and header.
///
/// It represents quantities such as a velocity, an acceleration or a force, and its units
/// depend on the quantity. [`Vector3d::new`] sets the components only; set the optional fields
/// with struct update syntax, for example
/// `Vector3d { covariance: Some(vec![0.01; 9]), ..Vector3d::new(0.0, 0.0, 9.81) }`.
#[derive(Debug, Clone, PartialEq)]
pub struct Vector3d {
    /// The x component.
    pub x: f64,
    /// The y component.
    pub y: f64,
    /// The z component.
    pub z: f64,
    /// Optional flattened covariance matrix of the vector.
    ///
    /// It is usually 3x3 (9 values); the SDK does not check its length.
    pub covariance: Option<Vec<f64>>,
    /// Optional code for how the covariance matrix is parameterized.
    ///
    /// Its values are defined by the application or the data source.
    pub covariance_type: Option<i16>,
    /// Optional metadata of the measurement: timestamp, reference frame and sample counter.
    pub header: Option<Header>,
}

/// A rotation in 3D space as a quaternion, with optional covariance and header.
///
/// The components are in the order x, y, z, w, where `w` is the scalar part, so the identity
/// rotation is `Quaternion::new(0.0, 0.0, 0.0, 1.0)`. It should be a unit quaternion: the SDK
/// neither checks nor normalizes it.
#[derive(Debug, Clone, PartialEq)]
pub struct Quaternion {
    /// The x component of the vector part.
    pub x: f64,
    /// The y component of the vector part.
    pub y: f64,
    /// The z component of the vector part.
    pub z: f64,
    /// The scalar part.
    pub w: f64,
    /// Optional flattened covariance matrix of the rotation.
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

impl Vector3d {
    /// Creates a vector from its components, with no covariance and no header.
    #[must_use]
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
    /// Creates a quaternion from its components, scalar part `w` last, with no covariance and
    /// no header.
    #[must_use]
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

/// A read-only view of one [`Vector3d`] inside an Arrow record batch.
///
/// The view reads the values in place, without copying them; [`to_model`](Self::to_model)
/// copies them into an owned [`Vector3d`]. Get one from the view that contains the vector,
/// such as [`ImuView::acceleration`] or [`TransformView::translation`].
///
/// Column types, and the presence of required columns, are checked once per record batch when
/// the batch is read, so the accessors fail only on the values of this row. They return an
/// error of kind [`ErrorKind::Schema`] when a component is null or when the covariance list
/// contains a null item; optional values that are null, or whose column is missing, are
/// returned as `None`. [`to_model`](Self::to_model) fails on the same errors, including those
/// of the header view.
///
/// [`ImuView::acceleration`]: crate::ImuView::acceleration
/// [`ErrorKind::Schema`]: mosaico_core::ErrorKind::Schema
#[derive(Clone, Copy)]
pub struct Vector3dView<'a> {
    columns: &'a Vector3dColumns,
    row: usize,
}

impl<'a> Vector3dView<'a> {
    pub(crate) fn new(columns: &'a Vector3dColumns, row: usize) -> Self {
        Self { columns, row }
    }

    /// Returns the x component.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the x component is null
    /// in this row.
    pub fn x(&self) -> Result<f64> {
        self.columns.x.get(self.row)
    }

    /// Returns the y component.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the y component is null
    /// in this row.
    pub fn y(&self) -> Result<f64> {
        self.columns.y.get(self.row)
    }

    /// Returns the z component.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the z component is null
    /// in this row.
    pub fn z(&self) -> Result<f64> {
        self.columns.z.get(self.row)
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

    /// Returns the header, or `None` if it is not set.
    #[must_use]
    pub fn header(&self) -> Option<HeaderView<'a>> {
        self.columns.extras.header(self.row)
    }

    /// Copies the vector into an owned [`Vector3d`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if a required value is
    /// null in this row or a list holds a null item.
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

/// A read-only view of one [`Quaternion`] inside an Arrow record batch.
///
/// The view reads the values in place, without copying them; [`to_model`](Self::to_model)
/// copies them into an owned [`Quaternion`]. Get one from the view that contains the rotation,
/// such as [`PoseView::orientation`] or [`TransformView::rotation`].
///
/// Column types, and the presence of required columns, are checked once per record batch when
/// the batch is read, so the accessors fail only on the values of this row. They return an
/// error of kind [`ErrorKind::Schema`] when a component is null or when the covariance list
/// contains a null item; optional values that are null, or whose column is missing, are
/// returned as `None`. [`to_model`](Self::to_model) fails on the same errors, including those
/// of the header view.
///
/// [`ErrorKind::Schema`]: mosaico_core::ErrorKind::Schema
#[derive(Clone, Copy)]
pub struct QuaternionView<'a> {
    columns: &'a QuaternionColumns,
    row: usize,
}

impl<'a> QuaternionView<'a> {
    pub(crate) fn new(columns: &'a QuaternionColumns, row: usize) -> Self {
        Self { columns, row }
    }

    /// Returns the x component of the vector part.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the x component is null
    /// in this row.
    pub fn x(&self) -> Result<f64> {
        self.columns.x.get(self.row)
    }

    /// Returns the y component of the vector part.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the y component is null
    /// in this row.
    pub fn y(&self) -> Result<f64> {
        self.columns.y.get(self.row)
    }

    /// Returns the z component of the vector part.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the z component is null
    /// in this row.
    pub fn z(&self) -> Result<f64> {
        self.columns.z.get(self.row)
    }

    /// Returns the scalar part.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the scalar part is null
    /// in this row.
    pub fn w(&self) -> Result<f64> {
        self.columns.w.get(self.row)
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

    /// Returns the header, or `None` if it is not set.
    #[must_use]
    pub fn header(&self) -> Option<HeaderView<'a>> {
        self.columns.extras.header(self.row)
    }

    /// Copies the quaternion into an owned [`Quaternion`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if a required value is
    /// null in this row or a list holds a null item.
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

pub(crate) fn extras_size(covariance: Option<&[f64]>, header: Option<&Header>) -> usize {
    6 + covariance.map_or(0, |c| c.len() * COMPONENT_BYTES) + header_size(header)
}

impl Vector3d {
    pub(crate) fn size(value: Option<&Self>) -> usize {
        3 * COMPONENT_BYTES
            + extras_size(
                value.and_then(|v| v.covariance.as_deref()),
                value.and_then(|v| v.header.as_ref()),
            )
    }

    pub(crate) fn check(&self) -> Result<()> {
        check_header(self.header.as_ref())
    }
}

impl Quaternion {
    pub(crate) fn size(value: Option<&Self>) -> usize {
        4 * COMPONENT_BYTES
            + extras_size(
                value.and_then(|q| q.covariance.as_deref()),
                value.and_then(|q| q.header.as_ref()),
            )
    }

    pub(crate) fn check(&self) -> Result<()> {
        check_header(self.header.as_ref())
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

    pub(crate) fn finish(&mut self) -> [ArrayRef; 3] {
        [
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
        let mut columns = Vec::from(self.extras.finish());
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
        let mut columns = Vec::from(self.extras.finish());
        columns.push(Arc::new(self.x.finish()));
        columns.push(Arc::new(self.y.finish()));
        columns.push(Arc::new(self.z.finish()));
        columns.push(Arc::new(self.w.finish()));
        columns
    }
}

/// A 2D vector, with optional covariance and header.
///
/// Its units depend on the quantity: for example, the offset of a [`Roi`] is in pixels.
/// [`Vector2d::new`] sets the components only; set the optional fields with struct update
/// syntax.
///
/// [`Roi`]: crate::Roi
#[derive(Debug, Clone, PartialEq)]
pub struct Vector2d {
    /// The x component.
    pub x: f64,
    /// The y component.
    pub y: f64,
    /// Optional flattened covariance matrix of the vector.
    ///
    /// It is usually 2x2 (4 values); the SDK does not check its length.
    pub covariance: Option<Vec<f64>>,
    /// Optional code for how the covariance matrix is parameterized.
    ///
    /// Its values are defined by the application or the data source.
    pub covariance_type: Option<i16>,
    /// Optional metadata of the measurement: timestamp, reference frame and sample counter.
    pub header: Option<Header>,
}

impl Vector2d {
    /// Creates a vector from its components, with no covariance and no header.
    #[must_use]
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

/// A point in 3D space, such as the position of a [`Pose`].
///
/// It is the same type as [`Vector3d`]: the name marks a location rather than a direction.
pub type Point3d = Vector3d;
/// A view of a [`Point3d`]: the same type as [`Vector3dView`], returned by
/// [`PoseView::position`].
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

/// A read-only view of one [`Vector2d`] inside an Arrow record batch.
///
/// The view reads the values in place, without copying them; [`to_model`](Self::to_model)
/// copies them into an owned [`Vector2d`]. Get one from the view that contains the vector,
/// such as [`RoiView::offset`] or [`CameraInfoView::binning`].
///
/// Column types, and the presence of required columns, are checked once per record batch when
/// the batch is read, so the accessors fail only on the values of this row. They return an
/// error of kind [`ErrorKind::Schema`] when a component is null or when the covariance list
/// contains a null item; optional values that are null, or whose column is missing, are
/// returned as `None`. [`to_model`](Self::to_model) fails on the same errors, including those
/// of the header view.
///
/// [`RoiView::offset`]: crate::RoiView::offset
/// [`CameraInfoView::binning`]: crate::CameraInfoView::binning
/// [`ErrorKind::Schema`]: mosaico_core::ErrorKind::Schema
#[derive(Clone, Copy)]
pub struct Vector2dView<'a> {
    columns: &'a Vector2dColumns,
    row: usize,
}

impl<'a> Vector2dView<'a> {
    pub(crate) fn new(columns: &'a Vector2dColumns, row: usize) -> Self {
        Self { columns, row }
    }

    /// Returns the x component.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the x component is null
    /// in this row.
    pub fn x(&self) -> Result<f64> {
        self.columns.x.get(self.row)
    }

    /// Returns the y component.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the y component is null
    /// in this row.
    pub fn y(&self) -> Result<f64> {
        self.columns.y.get(self.row)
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

    /// Returns the header, or `None` if it is not set.
    #[must_use]
    pub fn header(&self) -> Option<HeaderView<'a>> {
        self.columns.extras.header(self.row)
    }

    /// Copies the vector into an owned [`Vector2d`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if a required value is
    /// null in this row or a list holds a null item.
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
    pub(crate) fn size(value: Option<&Self>) -> usize {
        2 * COMPONENT_BYTES
            + extras_size(
                value.and_then(|v| v.covariance.as_deref()),
                value.and_then(|v| v.header.as_ref()),
            )
    }

    pub(crate) fn check(&self) -> Result<()> {
        check_header(self.header.as_ref())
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
        let mut columns = Vec::from(self.extras.finish());
        columns.push(Arc::new(self.x.finish()));
        columns.push(Arc::new(self.y.finish()));
        columns
    }
}

/// A rigid-body transformation between two coordinate frames, with optional covariance and
/// header.
///
/// It is made of a translation and a rotation, and typically describes where a component is
/// relative to another, for example a camera relative to the robot base. The header's
/// `frame_id` usually names the parent frame and `target_frame_id` the child frame. A
/// [`FrameTransform`] holds a list of transforms.
///
/// [`FrameTransform`]: crate::FrameTransform
#[derive(Debug, Clone, PartialEq)]
pub struct Transform {
    /// The translation, usually in meters.
    pub translation: Vector3d,
    /// The rotation.
    pub rotation: Quaternion,
    /// The identifier of the child coordinate frame, or `None` if not given. The child frame is
    /// the frame that the transform places relative to the parent frame, which the header's
    /// `frame_id` usually names.
    pub target_frame_id: Option<String>,
    /// Optional flattened covariance matrix of the translation and rotation together.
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

/// A read-only view of one [`Transform`] inside an Arrow record batch.
///
/// The view reads the values in place, without copying them; [`to_model`](Self::to_model)
/// copies them into an owned [`Transform`]. Get them from [`FrameTransformView::transforms`].
///
/// Column types, and the presence of required columns, are checked once per record batch when
/// the batch is read, so the accessors fail only on the values of this row. They return an
/// error of kind [`ErrorKind::Schema`] when the translation or the rotation is null or when
/// the covariance list contains a null item; optional values that are null, or whose column is
/// missing, are returned as `None`. [`to_model`](Self::to_model) fails on the same errors,
/// including those of the nested views.
///
/// [`FrameTransformView::transforms`]: crate::FrameTransformView::transforms
/// [`ErrorKind::Schema`]: mosaico_core::ErrorKind::Schema
#[derive(Clone, Copy)]
pub struct TransformView<'a> {
    columns: &'a TransformColumns,
    row: usize,
}

impl<'a> TransformView<'a> {
    pub(crate) fn new(columns: &'a TransformColumns, row: usize) -> Self {
        Self { columns, row }
    }

    /// Returns the translation.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the translation is null
    /// in this row.
    pub fn translation(&self) -> Result<Vector3dView<'a>> {
        let columns = self.columns.translation.get(self.row)?;
        Ok(Vector3dView::new(columns, self.row))
    }

    /// Returns the rotation.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the rotation is null in
    /// this row.
    pub fn rotation(&self) -> Result<QuaternionView<'a>> {
        let columns = self.columns.rotation.get(self.row)?;
        Ok(QuaternionView::new(columns, self.row))
    }

    /// Returns the identifier of the child coordinate frame, or `None` if it is not set.
    #[must_use]
    pub fn target_frame_id(&self) -> Option<&'a str> {
        self.columns.target_frame_id.get(self.row)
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

    /// Returns the header, or `None` if it is not set.
    #[must_use]
    pub fn header(&self) -> Option<HeaderView<'a>> {
        self.columns.extras.header(self.row)
    }

    /// Copies the transform into an owned [`Transform`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if a required value is
    /// null in this row or a list holds a null item.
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
        Vector3d::size(Some(&self.translation))
            + Quaternion::size(Some(&self.rotation))
            + 4
            + self.target_frame_id.as_ref().map_or(0, String::len)
            + extras_size(self.covariance.as_deref(), self.header.as_ref())
    }

    pub(crate) fn check(&self) -> Result<()> {
        at("translation", self.translation.check())?;
        at("rotation", self.rotation.check())?;
        check_header(self.header.as_ref())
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
        let mut columns = Vec::from(self.extras.finish());
        columns.push(self.translation.finish());
        columns.push(self.rotation.finish());
        columns.push(Arc::new(self.target_frame_id.finish()));
        columns
    }
}

/// The position and orientation of an object, with optional covariance and header.
///
/// Unlike a [`Transform`], which describes the shift between two coordinate frames, a pose
/// describes the state of an object: where it is and which way it faces, in a global or local
/// frame that the header's `frame_id` usually names.
#[derive(Debug, Clone, PartialEq)]
pub struct Pose {
    /// The position of the object, usually in meters.
    pub position: Point3d,
    /// The orientation of the object.
    pub orientation: Quaternion,
    /// Optional flattened covariance matrix of the position and orientation together.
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

/// A read-only view of one [`Pose`] inside an Arrow record batch.
///
/// The view reads the values in place, without copying them; [`to_model`](Self::to_model)
/// copies them into an owned [`Pose`]. Get one from [`MotionStateView::pose`].
///
/// Column types, and the presence of required columns, are checked once per record batch when
/// the batch is read, so the accessors fail only on the values of this row. They return an
/// error of kind [`ErrorKind::Schema`] when the position or the orientation is null or when
/// the covariance list contains a null item; optional values that are null, or whose column is
/// missing, are returned as `None`. [`to_model`](Self::to_model) fails on the same errors,
/// including those of the nested views.
///
/// [`MotionStateView::pose`]: crate::MotionStateView::pose
/// [`ErrorKind::Schema`]: mosaico_core::ErrorKind::Schema
#[derive(Clone, Copy)]
pub struct PoseView<'a> {
    columns: &'a PoseColumns,
    row: usize,
}

impl<'a> PoseView<'a> {
    pub(crate) fn new(columns: &'a PoseColumns, row: usize) -> Self {
        Self { columns, row }
    }

    /// Returns the position.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the position is null in
    /// this row.
    pub fn position(&self) -> Result<Point3dView<'a>> {
        let columns = self.columns.position.get(self.row)?;
        Ok(Vector3dView::new(columns, self.row))
    }

    /// Returns the orientation.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the orientation is null
    /// in this row.
    pub fn orientation(&self) -> Result<QuaternionView<'a>> {
        let columns = self.columns.orientation.get(self.row)?;
        Ok(QuaternionView::new(columns, self.row))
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

    /// Returns the header, or `None` if it is not set.
    #[must_use]
    pub fn header(&self) -> Option<HeaderView<'a>> {
        self.columns.extras.header(self.row)
    }

    /// Copies the pose into an owned [`Pose`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if a required value is
    /// null in this row or a list holds a null item.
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
        Vector3d::size(Some(&self.position))
            + Quaternion::size(Some(&self.orientation))
            + extras_size(self.covariance.as_deref(), self.header.as_ref())
    }

    pub(crate) fn check(&self) -> Result<()> {
        at("position", self.position.check())?;
        at("orientation", self.orientation.check())?;
        check_header(self.header.as_ref())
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
        let mut columns = Vec::from(self.extras.finish());
        columns.push(self.position.finish());
        columns.push(self.orientation.finish());
        columns
    }
}
