use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Fields};
use mosaico_core::columns::RequiredString;
use mosaico_core::{Decode, Encode, Ontology, RecordBuilder, Result};

/// A message that holds one UTF-8 string.
///
/// It matches the Python `String` class, and its ontology tag ([`Ontology::TAG`]) is
/// `"String"`.
#[derive(Debug, Clone, PartialEq)]
pub struct StringData {
    /// The text.
    pub data: String,
}

pub struct StringDataColumns {
    data: RequiredString,
}

/// A read-only view of one [`StringData`] record inside an Arrow record batch.
///
/// When you read a topic with [`TopicHandler::get_data_streamer`], each [`Message::data`] is
/// such a view. It reads the text in place, without copying it; [`to_model`](Self::to_model)
/// copies it into an owned [`StringData`].
///
/// The column type, and the presence of the column, are checked once per record batch when the
/// batch is read, so the accessors fail only on the value of this row: they return an error of
/// kind [`ErrorKind::Schema`] when the text is null.
///
/// [`TopicHandler::get_data_streamer`]: mosaico_core::TopicHandler::get_data_streamer
/// [`Message::data`]: mosaico_core::Message::data
/// [`ErrorKind::Schema`]: mosaico_core::ErrorKind::Schema
#[derive(Clone, Copy)]
pub struct StringDataView<'a> {
    columns: &'a StringDataColumns,
    row: usize,
}

impl<'a> StringDataView<'a> {
    /// Returns the text.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the text is null in
    /// this row.
    pub fn data(&self) -> Result<&'a str> {
        self.columns.data.get(self.row)
    }

    /// Copies the text into an owned [`StringData`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the text is null in
    /// this row.
    pub fn to_model(&self) -> Result<StringData> {
        Ok(StringData {
            data: self.data()?.to_owned(),
        })
    }
}

impl Ontology for StringData {
    const TAG: &'static str = "String";
}

impl Decode for StringData {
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

/// Collects [`StringData`] values into the Arrow column of a record batch.
///
/// It is the [`Encode::Builder`] of [`StringData`]: [`TopicDataWriter::push`] uses it to buffer
/// the values you push, so you rarely need it directly. [`RecordBuilder::finish`] returns the
/// column of the `data` field with its name, without the `timestamp_ns` column that the topic
/// writer adds.
///
/// [`TopicDataWriter::push`]: mosaico_core::TopicDataWriter::push
#[derive(Default)]
pub struct StringDataBuilder {
    data: StringBuilder,
}

impl RecordBuilder<StringData> for StringDataBuilder {
    fn append(&mut self, value: &StringData) {
        self.data.append_value(&value.data);
    }

    fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
        vec![("data", Arc::new(self.data.finish()))]
    }
}

impl Encode for StringData {
    type Builder = StringDataBuilder;

    fn fields() -> Fields {
        Fields::from(vec![Field::new("data", DataType::Utf8, false)])
    }

    fn size(&self) -> usize {
        4 + self.data.len()
    }
}
