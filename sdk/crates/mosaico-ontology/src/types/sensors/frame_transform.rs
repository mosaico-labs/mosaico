use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_schema::Fields;
use mosaico_core::at;
use mosaico_core::build::{StructList, struct_list_field};
use mosaico_core::columns::RequiredStructList;
use mosaico_core::{Decode, Encode, Ontology, RecordBuilder, Result};

use crate::types::data::geometry::{Transform, TransformBuilder, TransformColumns, TransformView};

/// A list of transforms between coordinate frames, modeled after ROS
/// `tf2_msgs/msg/TFMessage`.
///
/// It has no header of its own: each [`Transform`] carries its own header and its own child
/// frame, in `target_frame_id`. Reads give a [`FrameTransformView`] of each row. It matches the
/// `FrameTransform` Python class of the ROS bridge, and its topics have the ontology tag
/// `FrameTransform`.
#[derive(Debug, Clone, PartialEq)]
pub struct FrameTransform {
    /// The transforms, each between two coordinate frames.
    pub transforms: Vec<Transform>,
}

pub struct FrameTransformColumns {
    transforms: RequiredStructList<TransformColumns>,
}

/// A view of one [`FrameTransform`] row of an Arrow record batch, read in place without
/// copying.
///
/// Data streamers give one per message, such as the `data` of each
/// [`mosaico_core::Message`] of a [`mosaico_core::TopicDataStreamer`].
/// [`to_model`](Self::to_model) copies the row into an owned [`FrameTransform`].
///
/// The names and types of the columns are checked once per batch, before any view is made.
/// The accessors then fail only on the values of this row, with
/// [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema). [`transforms`](Self::transforms)
/// fails when the list of transforms is null or holds a null transform.
/// [`to_model`](Self::to_model), like the accessors of each [`TransformView`], also fails when
/// a required field of a transform is null or a covariance list in it holds a null item.
#[derive(Clone, Copy)]
pub struct FrameTransformView<'a> {
    columns: &'a FrameTransformColumns,
    row: usize,
}

impl<'a> FrameTransformView<'a> {
    /// Returns an iterator over views of the transforms.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the list of transforms
    /// is null in this row or holds a null transform. It does not read the fields of the
    /// transforms: a null translation or rotation makes the accessor of that [`TransformView`]
    /// fail instead.
    pub fn transforms(&self) -> Result<impl ExactSizeIterator<Item = TransformView<'a>> + 'a> {
        let (columns, items) = self.columns.transforms.get(self.row)?;
        Ok(items.map(move |item| TransformView::new(columns, item)))
    }

    /// Copies the row into an owned [`FrameTransform`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if a required value is
    /// null in this row or a list holds a null item.
    pub fn to_model(&self) -> Result<FrameTransform> {
        Ok(FrameTransform {
            transforms: self
                .transforms()?
                .map(|t| t.to_model())
                .collect::<Result<_>>()?,
        })
    }
}

impl Ontology for FrameTransform {
    const TAG: &'static str = "FrameTransform";
}

impl Decode for FrameTransform {
    type Columns = FrameTransformColumns;
    type View<'a> = FrameTransformView<'a>;

    fn columns(batch: &RecordBatch) -> Result<FrameTransformColumns> {
        let array = StructArray::from(batch.clone());
        Ok(FrameTransformColumns {
            transforms: RequiredStructList::new(&array, "", "transforms", TransformColumns::new)?,
        })
    }

    fn view(columns: &FrameTransformColumns, row: usize) -> FrameTransformView<'_> {
        FrameTransformView { columns, row }
    }

    fn from_view(view: &FrameTransformView<'_>) -> Result<FrameTransform> {
        view.to_model()
    }
}

/// Collects [`FrameTransform`] values into the Arrow columns of a record batch.
///
/// It is the [`RecordBuilder`] of [`FrameTransform`]: a
/// [`TopicDataWriter`](mosaico_core::TopicDataWriter) uses it to turn pushed values into record
/// batches, so most code never needs it. [`append`](RecordBuilder::append) adds one value, and
/// [`finish`](RecordBuilder::finish) returns the name and the column of each field of
/// [`Encode::fields`], and leaves the builder empty. The builder does not check the values:
/// call [`Encode::check`] first, as
/// [`TopicDataWriter::push`](mosaico_core::TopicDataWriter::push) does.
#[derive(Default)]
pub struct FrameTransformBuilder {
    transforms: StructList<Transform, TransformBuilder>,
}

impl RecordBuilder<FrameTransform> for FrameTransformBuilder {
    fn append(&mut self, value: &FrameTransform) {
        self.transforms.append(&value.transforms);
    }

    fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
        vec![("transforms", self.transforms.finish())]
    }
}

impl Encode for FrameTransform {
    type Builder = FrameTransformBuilder;

    fn fields() -> Fields {
        Fields::from(vec![struct_list_field::<Transform, TransformBuilder>(
            "transforms",
            false,
        )])
    }

    fn size(&self) -> usize {
        4 + self.transforms.iter().map(Transform::size).sum::<usize>()
    }

    fn check(&self) -> Result<()> {
        (self.transforms.iter().enumerate()).try_for_each(|(index, transform)| {
            at(format_args!("transforms[{index}]"), transform.check())
        })
    }
}
