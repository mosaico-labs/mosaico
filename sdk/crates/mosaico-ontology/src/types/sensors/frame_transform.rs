use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_schema::Fields;
use mosaico_core::at;
use mosaico_core::build::{StructList, struct_list_field};
use mosaico_core::columns::RequiredStructList;
use mosaico_core::{Encode, Format, Ontology, RecordBuilder, Result};

use crate::types::data::geometry::{Transform, TransformBuilder, TransformColumns, TransformView};

#[derive(Debug, Clone, PartialEq)]
pub struct FrameTransform {
    pub transforms: Vec<Transform>,
}

pub struct FrameTransformColumns {
    transforms: RequiredStructList<TransformColumns>,
}

#[derive(Clone, Copy)]
pub struct FrameTransformView<'a> {
    columns: &'a FrameTransformColumns,
    row: usize,
}

impl<'a> FrameTransformView<'a> {
    pub fn transforms(&self) -> Result<impl ExactSizeIterator<Item = TransformView<'a>> + 'a> {
        let (columns, items) = self.columns.transforms.get(self.row)?;
        Ok(items.map(move |item| TransformView::new(columns, item)))
    }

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

#[derive(Default)]
pub struct FrameTransformBuilder {
    transforms: StructList<Transform, TransformBuilder>,
}

impl RecordBuilder<FrameTransform> for FrameTransformBuilder {
    fn append(&mut self, value: &FrameTransform) {
        self.transforms.append(&value.transforms);
    }

    fn finish(&mut self) -> Vec<ArrayRef> {
        vec![self.transforms.finish()]
    }
}

impl Encode for FrameTransform {
    const FORMAT: Format = Format::Default;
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
