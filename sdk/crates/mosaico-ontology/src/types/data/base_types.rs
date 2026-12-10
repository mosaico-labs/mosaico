use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Fields};
use mosaico_core::columns::RequiredString;
use mosaico_core::{Encode, Format, Ontology, RecordBuilder, Result};

#[derive(Debug, Clone, PartialEq)]
pub struct StringData {
    pub data: String,
}

pub struct StringDataColumns {
    data: RequiredString,
}

#[derive(Clone, Copy)]
pub struct StringDataView<'a> {
    columns: &'a StringDataColumns,
    row: usize,
}

impl<'a> StringDataView<'a> {
    pub fn data(&self) -> Result<&'a str> {
        self.columns.data.get(self.row)
    }

    pub fn to_model(&self) -> Result<StringData> {
        Ok(StringData {
            data: self.data()?.to_owned(),
        })
    }
}

impl Ontology for StringData {
    const TAG: &'static str = "String";
    type Columns = StringDataColumns;
    type View<'a> = StringDataView<'a>;

    fn columns(batch: &RecordBatch) -> Result<StringDataColumns> {
        let array = StructArray::from(batch.clone());
        Ok(StringDataColumns {
            data: RequiredString::new(&array, "", "data")?,
        })
    }

    fn view(columns: &StringDataColumns, row: usize) -> StringDataView<'_> {
        StringDataView { columns, row }
    }

    fn from_view(view: &StringDataView<'_>) -> Result<StringData> {
        view.to_model()
    }
}

#[derive(Default)]
pub struct StringDataBuilder {
    data: StringBuilder,
}

impl RecordBuilder<StringData> for StringDataBuilder {
    fn append(&mut self, value: &StringData) {
        self.data.append_value(&value.data);
    }

    fn finish(&mut self) -> Vec<ArrayRef> {
        vec![Arc::new(self.data.finish())]
    }
}

impl Encode for StringData {
    const FORMAT: Format = Format::Default;
    type Builder = StringDataBuilder;

    fn fields() -> Fields {
        Fields::from(vec![Field::new("data", DataType::Utf8, false)])
    }

    fn size(&self) -> usize {
        self.data.len()
    }
}
