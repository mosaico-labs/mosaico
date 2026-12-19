use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, BooleanBuilder, Int32Builder, StringBuilder};
use arrow_array::types::Int32Type;
use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Fields};
use bytes::Bytes;
use mosaico_core::columns::{
    OptionalBool, OptionalStruct, Required, RequiredBinary, RequiredString,
};
use mosaico_core::{Decode, Encode, Error, Ontology, RecordBuilder, Result, SerializationFormat};

use crate::types::data::header::{
    Header, HeaderColumns, HeaderView, OptionalHeader, check_header, header_field, header_size,
};

/// The format in which the bytes of an image are stored.
///
/// Each format has a lowercase name, the string stored in the `format` column and returned
/// by [`as_str`](Self::as_str); [`Display`](fmt::Display) writes the same name. Parsing a
/// name with [`str::parse`] fails with
/// [`ErrorKind::InvalidArgument`](mosaico_core::ErrorKind::InvalidArgument) for an unknown
/// name, and names are case-sensitive.
///
/// An [`Image`] stores its pixels as [`Raw`](Self::Raw) or [`Png`](Self::Png); a
/// [`CompressedImage`] can use any format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ImageFormat {
    /// Uncompressed pixel bytes, stored as they are (`raw`).
    Raw,
    /// Portable Network Graphics, a lossless format (`png`).
    Png,
    /// JPEG, the usual lossy format for natural images (`jpeg`).
    Jpeg,
    /// JPEG under its other name (`jpg`). Parsing `jpg` gives this variant, not
    /// [`Jpeg`](Self::Jpeg).
    Jpg,
    /// Tagged Image File Format, common for 16-bit or scientific images (`tiff`).
    Tiff,
    /// An H.264 (AVC) video frame (`h264`). A frame can depend on the earlier frames of its
    /// stream, so frames must be decoded in order.
    H264,
    /// An H.265 (HEVC) video frame (`hevc`). A frame can depend on the earlier frames of its
    /// stream, so frames must be decoded in order.
    Hevc,
}

impl ImageFormat {
    /// Returns the lowercase name of the format, as stored in the `format` column.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Png => "png",
            Self::Jpeg => "jpeg",
            Self::Jpg => "jpg",
            Self::Tiff => "tiff",
            Self::H264 => "h264",
            Self::Hevc => "hevc",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "raw" => Self::Raw,
            "png" => Self::Png,
            "jpeg" => Self::Jpeg,
            "jpg" => Self::Jpg,
            "tiff" => Self::Tiff,
            "h264" => Self::H264,
            "hevc" => Self::Hevc,
            _ => return None,
        })
    }

    fn read(value: &str) -> Result<Self> {
        Self::parse(value).ok_or_else(|| Error::schema(unknown(value)))
    }
}

fn unknown(value: &str) -> String {
    format!("unknown image format '{value}'")
}

impl FromStr for ImageFormat {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::parse(value).ok_or_else(|| Error::invalid_argument(unknown(value)))
    }
}

impl fmt::Display for ImageFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An image stored as its pixel buffer, either raw or in a lossless PNG container.
///
/// The pixels are `height` rows of `stride` bytes each, row after row. `encoding` names the
/// pixel format, such as `rgb8` or `mono16`, and `is_bigendian` the byte order of
/// multi-byte values. With [`ImageFormat::Raw`], `data` holds these bytes as they are. With
/// [`ImageFormat::Png`], it holds them as an 8-bit grayscale PNG that is `stride` pixels
/// wide and `height` pixels tall, so every byte, padding included, is kept losslessly
/// whatever the pixel format. With the `png` crate feature, `Image::from_linear_pixels` and
/// `Image::to_linear_pixels` convert between the pixel bytes and this storage.
///
/// Images that a camera or a codec has already compressed, such as JPEG files or H.264
/// frames, belong in a [`CompressedImage`]. Reads give an [`ImageView`] of each row. It
/// matches the Python class of the same name, and its topics have the ontology tag `Image`.
#[derive(Debug, Clone, PartialEq)]
pub struct Image {
    /// Optional metadata of the image: timestamp, reference frame and sample counter.
    pub header: Option<Header>,
    /// The image bytes, stored as [`format`](Self::format) says.
    pub data: Bytes,
    /// How `data` is stored: [`ImageFormat::Raw`] or [`ImageFormat::Png`].
    pub format: ImageFormat,
    /// The width of the image, in pixels.
    pub width: i32,
    /// The height of the image, in pixels: the number of rows.
    pub height: i32,
    /// The length of one row, in bytes, padding included.
    pub stride: i32,
    /// The pixel format, such as `rgb8`, `bgr8`, `mono8`, `mono16` or `32FC1`.
    pub encoding: String,
    /// Whether multi-byte pixel values are big-endian. When `None`, the byte order of the
    /// system that reads the image is assumed.
    pub is_bigendian: Option<bool>,
}

pub struct ImageColumns {
    header: OptionalStruct<HeaderColumns>,
    data: RequiredBinary,
    format: RequiredString,
    width: Required<Int32Type>,
    height: Required<Int32Type>,
    stride: Required<Int32Type>,
    encoding: RequiredString,
    is_bigendian: OptionalBool,
}

/// A view of one [`Image`] row of an Arrow record batch, read in place without copying.
///
/// Data streamers give one per message, such as the `data` of each
/// [`mosaico_core::Message`] of a [`mosaico_core::TopicDataStreamer`].
/// [`to_model`](Self::to_model) copies the row into an owned [`Image`].
///
/// The names and types of the columns are checked once per batch, before any view is made.
/// The accessors that return [`Result`] then fail only on the values of this row, with
/// [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema): when a required field is null, or
/// when [`format`](Self::format) finds a name that is not an [`ImageFormat`]. Those that
/// return [`Option`] give `None` when the field is null or the batch has no such column.
#[derive(Clone, Copy)]
pub struct ImageView<'a> {
    columns: &'a ImageColumns,
    row: usize,
}

impl<'a> ImageView<'a> {
    /// Returns the header, or `None` if the row has none.
    #[must_use]
    pub fn header(&self) -> Option<HeaderView<'a>> {
        let columns = self.columns.header.get(self.row)?;
        Some(HeaderView::new(columns, self.row))
    }

    /// Returns the image bytes, stored as [`format`](Self::format) says.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the image bytes are
    /// null in this row.
    pub fn data(&self) -> Result<&'a [u8]> {
        self.columns.data.get(self.row)
    }

    /// Returns how the image bytes are stored.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the format is null in
    /// this row or is not an [`ImageFormat`].
    pub fn format(&self) -> Result<ImageFormat> {
        ImageFormat::read(self.columns.format.get(self.row)?)
    }

    /// Returns the width of the image, in pixels.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the width is null in
    /// this row.
    pub fn width(&self) -> Result<i32> {
        self.columns.width.get(self.row)
    }

    /// Returns the height of the image, in pixels.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the height is null in
    /// this row.
    pub fn height(&self) -> Result<i32> {
        self.columns.height.get(self.row)
    }

    /// Returns the length of one row, in bytes.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the row length is null
    /// in this row.
    pub fn stride(&self) -> Result<i32> {
        self.columns.stride.get(self.row)
    }

    /// Returns the pixel format, such as `rgb8` or `mono16`.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the pixel format is
    /// null in this row.
    pub fn encoding(&self) -> Result<&'a str> {
        self.columns.encoding.get(self.row)
    }

    /// Returns whether multi-byte pixel values are big-endian, or `None` if not given.
    #[must_use]
    pub fn is_bigendian(&self) -> Option<bool> {
        self.columns.is_bigendian.get(self.row)
    }

    /// Copies the row into an owned [`Image`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if a required value is
    /// null in this row or the format is not an [`ImageFormat`].
    pub fn to_model(&self) -> Result<Image> {
        Ok(Image {
            header: self.header().map(|h| h.to_model()).transpose()?,
            data: Bytes::copy_from_slice(self.data()?),
            format: self.format()?,
            width: self.width()?,
            height: self.height()?,
            stride: self.stride()?,
            encoding: self.encoding()?.to_owned(),
            is_bigendian: self.is_bigendian(),
        })
    }
}

impl Ontology for Image {
    const TAG: &'static str = "Image";
}

impl Decode for Image {
    type Columns = ImageColumns;
    type View<'a> = ImageView<'a>;

    fn columns(batch: &RecordBatch) -> Result<ImageColumns> {
        let array = StructArray::from(batch.clone());
        Ok(ImageColumns {
            header: OptionalStruct::new(&array, "", "header", HeaderColumns::new)?,
            data: RequiredBinary::new(&array, "", "data")?,
            format: RequiredString::new(&array, "", "format")?,
            width: Required::new(&array, "", "width")?,
            height: Required::new(&array, "", "height")?,
            stride: Required::new(&array, "", "stride")?,
            encoding: RequiredString::new(&array, "", "encoding")?,
            is_bigendian: OptionalBool::new(&array, "", "is_bigendian")?,
        })
    }

    fn view(columns: &ImageColumns, row: usize) -> ImageView<'_> {
        ImageView { columns, row }
    }

    fn from_view(view: &ImageView<'_>) -> Result<Image> {
        view.to_model()
    }
}

/// An image stored as a compressed blob, such as a JPEG or PNG file or an H.264 frame.
///
/// Unlike [`Image`], it has no width, height, stride or pixel encoding: the compressed data
/// carries them. This crate does not decode it: use an image or video decoder for its
/// [`format`](Self::format). Frames of video formats, [`ImageFormat::H264`] and
/// [`ImageFormat::Hevc`], can depend on the earlier frames of their stream, so decode the
/// frames of each topic in order, with one decoder per topic.
///
/// Reads give a [`CompressedImageView`] of each row. It matches the Python class of the
/// same name, and its topics have the ontology tag `CompressedImage`.
#[derive(Debug, Clone, PartialEq)]
pub struct CompressedImage {
    /// Optional metadata of the image: timestamp, reference frame and sample counter.
    pub header: Option<Header>,
    /// The compressed image bytes.
    pub data: Bytes,
    /// The compression format of `data`.
    pub format: ImageFormat,
}

pub struct CompressedImageColumns {
    header: OptionalStruct<HeaderColumns>,
    data: RequiredBinary,
    format: RequiredString,
}

/// A view of one [`CompressedImage`] row of an Arrow record batch, read in place without
/// copying.
///
/// Data streamers give one per message, such as the `data` of each
/// [`mosaico_core::Message`] of a [`mosaico_core::TopicDataStreamer`].
/// [`to_model`](Self::to_model) copies the row into an owned [`CompressedImage`].
///
/// The names and types of the columns are checked once per batch, before any view is made.
/// The accessors that return [`Result`] then fail only on the values of this row, with
/// [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema): when a required field is null, or
/// when [`format`](Self::format) finds a name that is not an [`ImageFormat`].
/// [`header`](Self::header) gives `None` when the row has no header.
#[derive(Clone, Copy)]
pub struct CompressedImageView<'a> {
    columns: &'a CompressedImageColumns,
    row: usize,
}

impl<'a> CompressedImageView<'a> {
    /// Returns the header, or `None` if the row has none.
    #[must_use]
    pub fn header(&self) -> Option<HeaderView<'a>> {
        let columns = self.columns.header.get(self.row)?;
        Some(HeaderView::new(columns, self.row))
    }

    /// Returns the compressed image bytes.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the image bytes are
    /// null in this row.
    pub fn data(&self) -> Result<&'a [u8]> {
        self.columns.data.get(self.row)
    }

    /// Returns the compression format of the image bytes.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if the format is null in
    /// this row or is not an [`ImageFormat`].
    pub fn format(&self) -> Result<ImageFormat> {
        ImageFormat::read(self.columns.format.get(self.row)?)
    }

    /// Copies the row into an owned [`CompressedImage`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::Schema`](mosaico_core::ErrorKind::Schema) if a required value is
    /// null in this row or the format is not an [`ImageFormat`].
    pub fn to_model(&self) -> Result<CompressedImage> {
        Ok(CompressedImage {
            header: self.header().map(|h| h.to_model()).transpose()?,
            data: Bytes::copy_from_slice(self.data()?),
            format: self.format()?,
        })
    }
}

impl Ontology for CompressedImage {
    const TAG: &'static str = "CompressedImage";
}

impl Decode for CompressedImage {
    type Columns = CompressedImageColumns;
    type View<'a> = CompressedImageView<'a>;

    fn columns(batch: &RecordBatch) -> Result<CompressedImageColumns> {
        let array = StructArray::from(batch.clone());
        Ok(CompressedImageColumns {
            header: OptionalStruct::new(&array, "", "header", HeaderColumns::new)?,
            data: RequiredBinary::new(&array, "", "data")?,
            format: RequiredString::new(&array, "", "format")?,
        })
    }

    fn view(columns: &CompressedImageColumns, row: usize) -> CompressedImageView<'_> {
        CompressedImageView { columns, row }
    }

    fn from_view(view: &CompressedImageView<'_>) -> Result<CompressedImage> {
        view.to_model()
    }
}

const IMAGE_FIXED_BYTES: usize = 25;

/// Collects [`Image`] values into the Arrow columns of a record batch.
///
/// It is the [`RecordBuilder`] of [`Image`]: a
/// [`TopicDataWriter`](mosaico_core::TopicDataWriter) uses it to turn pushed values into record
/// batches, so most code never needs it. [`append`](RecordBuilder::append) adds one value, and
/// [`finish`](RecordBuilder::finish) returns the name and the column of each field of
/// [`Encode::fields`], and leaves the builder empty. The builder does not check the values:
/// call [`Encode::check`] first, as
/// [`TopicDataWriter::push`](mosaico_core::TopicDataWriter::push) does. `append` panics if the
/// image bytes appended since the last `finish` pass `i32::MAX`, the most an Arrow `Binary`
/// column holds.
#[derive(Default)]
pub struct ImageBuilder {
    header: OptionalHeader,
    data: BinaryBuilder,
    format: StringBuilder,
    width: Int32Builder,
    height: Int32Builder,
    stride: Int32Builder,
    encoding: StringBuilder,
    is_bigendian: BooleanBuilder,
}

impl RecordBuilder<Image> for ImageBuilder {
    fn append(&mut self, value: &Image) {
        self.header.append(value.header.as_ref());
        self.data.append_value(&value.data);
        self.format.append_value(value.format.as_str());
        self.width.append_value(value.width);
        self.height.append_value(value.height);
        self.stride.append_value(value.stride);
        self.encoding.append_value(&value.encoding);
        self.is_bigendian.append_option(value.is_bigendian);
    }

    fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
        vec![
            ("header", self.header.finish()),
            ("data", Arc::new(self.data.finish())),
            ("format", Arc::new(self.format.finish())),
            ("width", Arc::new(self.width.finish())),
            ("height", Arc::new(self.height.finish())),
            ("stride", Arc::new(self.stride.finish())),
            ("encoding", Arc::new(self.encoding.finish())),
            ("is_bigendian", Arc::new(self.is_bigendian.finish())),
        ]
    }
}

impl Encode for Image {
    const SERIALIZATION_FORMAT: SerializationFormat = SerializationFormat::Image;
    type Builder = ImageBuilder;

    fn fields() -> Fields {
        Fields::from(vec![
            header_field(),
            Field::new("data", DataType::Binary, false),
            Field::new("format", DataType::Utf8, false),
            Field::new("width", DataType::Int32, false),
            Field::new("height", DataType::Int32, false),
            Field::new("stride", DataType::Int32, false),
            Field::new("encoding", DataType::Utf8, false),
            Field::new("is_bigendian", DataType::Boolean, true),
        ])
    }

    fn size(&self) -> usize {
        header_size(self.header.as_ref())
            + self.data.len()
            + self.format.as_str().len()
            + self.encoding.len()
            + IMAGE_FIXED_BYTES
    }

    fn check(&self) -> Result<()> {
        check_header(self.header.as_ref())
    }
}

/// Collects [`CompressedImage`] values into the Arrow columns of a record batch.
///
/// It is the [`RecordBuilder`] of [`CompressedImage`]: a
/// [`TopicDataWriter`](mosaico_core::TopicDataWriter) uses it to turn pushed values into record
/// batches, so most code never needs it. [`append`](RecordBuilder::append) adds one value, and
/// [`finish`](RecordBuilder::finish) returns the name and the column of each field of
/// [`Encode::fields`], and leaves the builder empty. The builder does not check the values:
/// call [`Encode::check`] first, as
/// [`TopicDataWriter::push`](mosaico_core::TopicDataWriter::push) does. `append` panics if the
/// image bytes appended since the last `finish` pass `i32::MAX`, the most an Arrow `Binary`
/// column holds.
#[derive(Default)]
pub struct CompressedImageBuilder {
    header: OptionalHeader,
    data: BinaryBuilder,
    format: StringBuilder,
}

impl RecordBuilder<CompressedImage> for CompressedImageBuilder {
    fn append(&mut self, value: &CompressedImage) {
        self.header.append(value.header.as_ref());
        self.data.append_value(&value.data);
        self.format.append_value(value.format.as_str());
    }

    fn finish(&mut self) -> Vec<(&'static str, ArrayRef)> {
        vec![
            ("header", self.header.finish()),
            ("data", Arc::new(self.data.finish())),
            ("format", Arc::new(self.format.finish())),
        ]
    }
}

impl Encode for CompressedImage {
    const SERIALIZATION_FORMAT: SerializationFormat = SerializationFormat::Image;
    type Builder = CompressedImageBuilder;

    fn fields() -> Fields {
        Fields::from(vec![
            header_field(),
            Field::new("data", DataType::Binary, false),
            Field::new("format", DataType::Utf8, false),
        ])
    }

    fn size(&self) -> usize {
        header_size(self.header.as_ref()) + self.data.len() + self.format.as_str().len() + 8
    }

    fn check(&self) -> Result<()> {
        check_header(self.header.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use mosaico_core::ErrorKind;

    use super::*;

    #[test]
    fn format_round_trip() {
        for format in ["raw", "png", "jpeg", "jpg", "tiff", "h264", "hevc"] {
            assert_eq!(ImageFormat::from_str(format).unwrap().as_str(), format);
        }
        let error = ImageFormat::from_str("bogus").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert!(error.to_string().contains("'bogus'"));
    }
}
