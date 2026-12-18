use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicPtr, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, ArrayRef, BinaryArray, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use mosaico_core::{Error, Result};
use png::{BitDepth, ColorType, Compression, DecodingError, Encoder, EncodingError};
use rayon::ThreadPool;
use rayon::prelude::*;

const MAX_COLUMN_BYTES: usize = i32::MAX as usize;
const MAX_PIXELS: usize = 178_956_970;

/// A borrowed raw image buffer, as the PNG encoders take it.
///
/// The buffer is `height` rows of `stride` bytes each. The encoders treat every byte as one
/// 8-bit grayscale pixel, so the PNG is `stride` pixels wide and `height` pixels tall
/// whatever the pixel format, and decoding it gives back the same bytes. They refuse a
/// buffer of more than 178,956,970 bytes, the size limit of [`decode_png`]. Available with
/// the `png` crate feature.
#[derive(Debug, Clone, Copy)]
pub struct Pixels<'a> {
    /// The image bytes, row after row: `height * stride` of them.
    pub data: &'a [u8],
    /// The number of rows.
    pub height: u32,
    /// The length of one row, in bytes, padding included.
    pub stride: u32,
}

/// Encodes a raw image buffer as a PNG.
///
/// Returns an 8-bit grayscale PNG that is `pixels.stride` pixels wide and `pixels.height`
/// pixels tall. [`decode_png`] gives back exactly the bytes of `pixels.data` from it. It is
/// how [`Image`](crate::Image) stores its pixels in
/// [`ImageFormat::Png`](crate::ImageFormat::Png). Available with the `png` crate feature.
///
/// # Errors
///
/// Fails with [`ErrorKind::InvalidArgument`](mosaico_core::ErrorKind::InvalidArgument) if
/// `pixels.data` is not `height * stride` bytes long, if the image is empty or holds more than
/// 178,956,970 bytes, the most that [`decode_png`] accepts, or if the PNG encoder fails.
pub fn encode_png(pixels: Pixels<'_>) -> Result<Vec<u8>> {
    let expected = pixels.height as usize * pixels.stride as usize;
    if pixels.data.len() != expected {
        return Err(Error::invalid_argument(format!(
            "image data is {} bytes, expected height {} x stride {}",
            pixels.data.len(),
            pixels.height,
            pixels.stride
        )));
    }
    if expected == 0 {
        return Err(Error::invalid_argument(
            "an empty image cannot be encoded as PNG".to_owned(),
        ));
    }
    if expected > MAX_PIXELS {
        return Err(Error::invalid_argument(format!(
            "image of {expected} bytes is too large to encode as PNG: the limit is {MAX_PIXELS} bytes"
        )));
    }
    let mut out = Vec::with_capacity(expected / 2);
    let mut encoder = Encoder::new(&mut out, pixels.stride, pixels.height);
    encoder.set_color(ColorType::Grayscale);
    encoder.set_depth(BitDepth::Eight);
    encoder.set_compression(Compression::Fast);
    let mut writer = encoder.write_header().map_err(failed)?;
    writer.write_image_data(pixels.data).map_err(failed)?;
    writer.finish().map_err(failed)?;
    Ok(out)
}

/// Encodes many raw image buffers as PNGs, in parallel.
///
/// Each image is encoded as [`encode_png`] does. Returns an Arrow `Binary` array with one
/// PNG per image, in the order given. Available with the `png` crate feature.
///
/// The parallel PNG helpers share one pool of threads per process. Its size is the positive
/// number in the `MOSAICO_PNG_THREADS` environment variable, if set; otherwise Rayon's default:
/// the `RAYON_NUM_THREADS` environment variable if it holds a positive number, else one thread
/// per logical CPU available to the process. The variables are read when the pool starts, at
/// the first parallel call.
///
/// # Errors
///
/// Fails with [`ErrorKind::InvalidArgument`](mosaico_core::ErrorKind::InvalidArgument) if
/// an image cannot be encoded (the message names its row), if the PNGs together exceed
/// `i32::MAX` bytes, the most a `Binary` array holds, or if the pool of threads cannot
/// start, for example because `MOSAICO_PNG_THREADS` is not a positive number.
pub fn encode_png_column(images: &[Pixels<'_>]) -> Result<BinaryArray> {
    let rows: Vec<_> = images.iter().copied().enumerate().collect();
    let encoded = encode_rows(&rows)?;
    binary_column(encoded.iter().map(|image| Some(image.as_slice())), ENCODED)
}

fn encode_rows(rows: &[(usize, Pixels<'_>)]) -> Result<Vec<Vec<u8>>> {
    pool()?.install(|| {
        rows.par_iter()
            .map(|(row, pixels)| {
                encode_png(*pixels).map_err(|e| Error::invalid_argument(format!("row {row}: {e}")))
            })
            .collect()
    })
}

const ENCODED: &str = "encoded images are {total} bytes, more than a binary column can hold: push fewer rows at a time";
const DECODED: &str = "decoded images are {total} bytes, more than a binary column can hold: decode fewer rows at a time";

fn too_large(message: &str, total: usize) -> Error {
    Error::invalid_argument(message.replace("{total}", &total.to_string()))
}

fn binary_column<'a>(
    values: impl Iterator<Item = Option<&'a [u8]>> + Clone,
    message: &str,
) -> Result<BinaryArray> {
    let total: usize = values.clone().flatten().map(<[u8]>::len).sum();
    if total > MAX_COLUMN_BYTES {
        return Err(too_large(message, total));
    }
    Ok(BinaryArray::from_iter(values))
}

fn decoded_size(data: &[u8]) -> Result<usize> {
    let reader = png::Decoder::new(std::io::Cursor::new(data))
        .read_info()
        .map_err(decode_failed)?;
    let info = reader.info();
    let pixels = (info.width as usize).saturating_mul(info.height as usize);
    let per_pixel = match (info.color_type, info.bit_depth) {
        (
            ColorType::Grayscale | ColorType::Indexed,
            BitDepth::One | BitDepth::Two | BitDepth::Four,
        ) => 1,
        (ColorType::Grayscale, BitDepth::Sixteen) => 2,
        (ColorType::GrayscaleAlpha | ColorType::Rgba, BitDepth::Sixteen) => 4,
        (ColorType::Rgb, BitDepth::Sixteen) => 3,
        (color, _) => color.samples(),
    };
    Ok(pixels.saturating_mul(per_pixel))
}

fn check_decoded(rows: &[(usize, &[u8])]) -> Result<()> {
    let mut total = 0usize;
    for (row, data) in rows {
        let size =
            decoded_size(data).map_err(|e| Error::invalid_argument(format!("row {row}: {e}")))?;
        total = total.saturating_add(size);
    }
    if total > MAX_COLUMN_BYTES {
        return Err(too_large(DECODED, total));
    }
    Ok(())
}

const THREADS_VARIABLE: &str = "MOSAICO_PNG_THREADS";

fn threads() -> Result<usize> {
    let Ok(value) = std::env::var(THREADS_VARIABLE) else {
        return Ok(0);
    };
    match value.trim().parse::<usize>() {
        Ok(threads) if threads > 0 => Ok(threads),
        _ => Err(Error::invalid_argument(format!(
            "{THREADS_VARIABLE} must be a positive number of threads, not '{value}'"
        ))),
    }
}

struct ProcessPool {
    pid: u32,
    pool: ThreadPool,
}

fn pool() -> Result<&'static ThreadPool> {
    static CURRENT: AtomicPtr<ProcessPool> = AtomicPtr::new(ptr::null_mut());

    let pid = std::process::id();
    let mut current = CURRENT.load(Ordering::Acquire);
    loop {
        // SAFETY: a pool stored in `CURRENT` is never freed, so `current` is null or valid. It was
        // stored with `Release` and loaded with `Acquire`, so this thread sees all of it.
        if let Some(installed) = unsafe { current.as_ref() }
            && installed.pid == pid
        {
            return Ok(&installed.pool);
        }
        let pool = rayon::ThreadPoolBuilder::new()
            .thread_name(|i| format!("mosaico-png-{i}"))
            .num_threads(threads()?)
            .build()
            .map_err(|e| Error::invalid_argument(format!("cannot start the PNG threads: {e}")))?;
        let new = Box::into_raw(Box::new(ProcessPool { pid, pool }));
        match CURRENT.compare_exchange(current, new, Ordering::AcqRel, Ordering::Acquire) {
            // SAFETY: `new` is now stored in `CURRENT`, so this pool is never freed.
            Ok(_) => return Ok(unsafe { &(*new).pool }),
            Err(installed) => {
                // SAFETY: `new` comes from `Box::into_raw` and was not stored, so nothing else
                // points to it.
                drop(unsafe { Box::from_raw(new) });
                current = installed;
            }
        }
    }
}

/// Encodes the raw rows of an [`Image`](crate::Image) record batch as PNG.
///
/// The batch needs at least the `data`, `format`, `height` and `stride` columns of an
/// `Image`. Every row whose `format` is `raw` is encoded with [`encode_png`] and marked
/// `png`, unless it is empty: no bytes, with a `height` or `stride` of 0. The other rows and
/// columns are kept as they are. The rows are encoded in parallel, on the threads described
/// at [`encode_png_column`]. Available with the `png` crate feature.
///
/// Returns a new batch with the same schema, except that `data` is always `Binary` and
/// `format` always `Utf8`, whatever their type in the input, so that the batches can be
/// concatenated. A batch with nothing to encode and these types already is returned as it
/// is.
///
/// # Errors
///
/// Fails with [`ErrorKind::InvalidArgument`](mosaico_core::ErrorKind::InvalidArgument) if
/// one of the four columns is missing or has an unexpected type (`data` must be binary,
/// `format` a string, `height` and `stride` `Int32`), if a raw row has a null or negative
/// `height` or `stride` or a null `data`, if a row cannot be encoded (the message names its
/// row), if the encoded `data` column would exceed `i32::MAX` bytes, or if the pool of
/// threads cannot start.
pub fn encode_png_batch(batch: &RecordBatch) -> Result<RecordBatch> {
    let rows = batch.num_rows();
    let data = binary_values(column(batch, "data")?)?;
    let formats = string_values(column(batch, "format")?)?;
    let heights = int32_values(column(batch, "height")?)?;
    let strides = int32_values(column(batch, "stride")?)?;
    let empty = |row: usize| {
        data[row].is_some_and(<[u8]>::is_empty)
            && (heights[row] == Some(0) || strides[row] == Some(0))
    };
    let raw: Vec<usize> = (0..rows)
        .filter(|&row| formats[row] == Some("raw") && !empty(row))
        .collect();
    if raw.is_empty() && plain(batch)? {
        return Ok(batch.clone());
    }
    let mut pixels = Vec::with_capacity(raw.len());
    for &row in &raw {
        let (Some(data), Some(height), Some(stride)) = (data[row], heights[row], strides[row])
        else {
            return Err(Error::invalid_argument(format!(
                "row {row}: 'data', 'height' and 'stride' must not be null"
            )));
        };
        let size = |value: i32, name: &str| {
            u32::try_from(value).map_err(|_| {
                Error::invalid_argument(format!("row {row}: '{name}' must not be negative"))
            })
        };
        let image = Pixels {
            data,
            height: size(height, "height")?,
            stride: size(stride, "stride")?,
        };
        pixels.push((row, image));
    }
    let encoded = encode_rows(&pixels)?;
    replace_rows(batch, &data, &formats, &raw, &encoded, "png")
}

/// Decodes a PNG back to raw image bytes, row after row.
///
/// From a PNG made by [`encode_png`] it returns exactly the bytes that were encoded. Other
/// PNGs give the same pixel values as Pillow:
///
/// - bit depths below 8 are expanded to one byte per pixel, with grayscale scaled to 0-255;
/// - palette images give their palette indices, not colors;
/// - 8-bit images give their samples unchanged;
/// - 16-bit grayscale gives little-endian 16-bit values;
/// - 16-bit RGB and RGBA are reduced to 8 bits per sample;
/// - 16-bit grayscale with alpha becomes 8-bit RGBA.
///
/// Available with the `png` crate feature.
///
/// # Errors
///
/// Fails with [`ErrorKind::InvalidArgument`](mosaico_core::ErrorKind::InvalidArgument) if
/// `data` is not a valid PNG, if the image has more than 178,956,970 pixels (the limit of
/// Pillow) or would take more than `i32::MAX` bytes once decoded, or if the memory for it
/// cannot be allocated.
pub fn decode_png(data: &[u8]) -> Result<Vec<u8>> {
    let limits = png::Limits {
        bytes: MAX_COLUMN_BYTES,
    };
    let mut reader = png::Decoder::new_with_limits(std::io::Cursor::new(data), limits)
        .read_info()
        .map_err(decode_failed)?;
    let (width, height) = (reader.info().width, reader.info().height);
    let pixels = (width as usize).checked_mul(height as usize);
    let size = match (pixels, reader.output_buffer_size()) {
        (Some(pixels), Some(size)) if pixels <= MAX_PIXELS && size <= MAX_COLUMN_BYTES => size,
        _ => {
            return Err(Error::invalid_argument(format!(
                "png image of {width}x{height} pixels is too large to decode: the limit is {MAX_PIXELS} pixels and {MAX_COLUMN_BYTES} bytes"
            )));
        }
    };
    let mut out = Vec::new();
    out.try_reserve_exact(size).map_err(|_| {
        Error::invalid_argument(format!(
            "cannot allocate {size} bytes to decode the png image"
        ))
    })?;
    out.resize(size, 0);
    let info = reader.next_frame(&mut out).map_err(decode_failed)?;
    out.truncate(info.buffer_size());
    Ok(as_pillow(out, &info))
}

fn as_pillow(data: Vec<u8>, info: &png::OutputInfo) -> Vec<u8> {
    let depth = info.bit_depth as usize;
    match (info.color_type, info.bit_depth) {
        (ColorType::Grayscale, BitDepth::One | BitDepth::Two | BitDepth::Four) => {
            unpack(&data, info, 255 / ((1 << depth) - 1))
        }
        (ColorType::Indexed, BitDepth::One | BitDepth::Two | BitDepth::Four) => {
            unpack(&data, info, 1)
        }
        (ColorType::Grayscale, BitDepth::Sixteen) => {
            let mut data = data;
            for sample in data.as_chunks_mut::<2>().0 {
                sample.swap(0, 1);
            }
            data
        }
        (ColorType::GrayscaleAlpha, BitDepth::Sixteen) => data
            .as_chunks::<4>()
            .0
            .iter()
            .flat_map(|[gray, _, alpha, _]| [*gray, *gray, *gray, *alpha])
            .collect(),
        (ColorType::Rgb | ColorType::Rgba, BitDepth::Sixteen) => data
            .as_chunks::<2>()
            .0
            .iter()
            .map(|[high, _]| *high)
            .collect(),
        _ => data,
    }
}

fn unpack(data: &[u8], info: &png::OutputInfo, scale: u8) -> Vec<u8> {
    let depth = info.bit_depth as usize;
    let mask = (1u8 << depth) - 1;
    let width = info.width as usize;
    let mut out = Vec::with_capacity(width * info.height as usize);
    for row in data.chunks(info.line_size).take(info.height as usize) {
        for x in 0..width {
            let bit = x * depth;
            let value = (row[bit / 8] >> (8 - depth - bit % 8)) & mask;
            out.push(value * scale);
        }
    }
    out
}

/// Decodes many PNGs back to raw image bytes, in parallel.
///
/// Each PNG is decoded as [`decode_png`] does, on the threads described at
/// [`encode_png_column`]. Returns an Arrow `Binary` array with the raw bytes of each image,
/// in the order given. Available with the `png` crate feature.
///
/// # Errors
///
/// Fails with [`ErrorKind::InvalidArgument`](mosaico_core::ErrorKind::InvalidArgument) if
/// a PNG cannot be decoded (the message names its row), if the decoded images together
/// would exceed `i32::MAX` bytes, the most a `Binary` array holds, or if the pool of threads
/// cannot start. The headers and the total size are checked before any image is decoded.
pub fn decode_png_column(images: &[&[u8]]) -> Result<BinaryArray> {
    let rows: Vec<_> = images.iter().copied().enumerate().collect();
    check_decoded(&rows)?;
    let decoded = decode_rows(&rows)?;
    binary_column(decoded.iter().map(|image| Some(image.as_slice())), DECODED)
}

fn decode_rows(rows: &[(usize, &[u8])]) -> Result<Vec<Vec<u8>>> {
    pool()?.install(|| {
        rows.par_iter()
            .map(|(row, data)| {
                decode_png(data).map_err(|e| Error::invalid_argument(format!("row {row}: {e}")))
            })
            .collect()
    })
}

/// Decodes the PNG rows of an [`Image`](crate::Image) record batch back to raw bytes.
///
/// Every row whose `format` is `png` is decoded with [`decode_png`] and marked `raw`; the
/// other rows and columns are kept as they are. Besides `data` and `format`, the batch must
/// have the `height` and `stride` columns of an `Image`, so a
/// [`CompressedImage`](crate::CompressedImage) batch is refused. The rows are decoded in
/// parallel, on the threads described at [`encode_png_column`]; [`decode_png_batches`]
/// decodes the rows of many batches together. Available with the `png` crate feature.
///
/// Returns a new batch with the same schema, except that `data` is always `Binary` and
/// `format` always `Utf8`, whatever their type in the input. A batch with nothing to decode
/// and these types already is returned as it is.
///
/// # Errors
///
/// Fails with [`ErrorKind::InvalidArgument`](mosaico_core::ErrorKind::InvalidArgument) if
/// one of the four columns is missing, if `data` is not binary or `format` not a string,
/// if a `png` row has a null `data`, is not a valid PNG or is too large to decode (the
/// message names its row), if the decoded `data` column would exceed `i32::MAX` bytes, or
/// if the pool of threads cannot start. The headers and the total size are checked before
/// any row is decoded.
pub fn decode_png_batch(batch: &RecordBatch) -> Result<RecordBatch> {
    let mut decoded = decode_png_batches(std::slice::from_ref(batch))?;
    Ok(decoded.remove(0))
}

/// Decodes the PNG rows of many [`Image`](crate::Image) record batches, all rows in
/// parallel.
///
/// Each batch is decoded as [`decode_png_batch`] does, but the rows of all the batches share
/// the threads, which helps when each batch holds few rows, as image batches read from a
/// topic often do. Returns one batch per input batch, in the same order. Available with the
/// `png` crate feature.
///
/// # Errors
///
/// Fails as [`decode_png_batch`] does, and returns no batch if any of them fails. The rows
/// named in the messages are counted across all the batches, in order.
pub fn decode_png_batches(batches: &[RecordBatch]) -> Result<Vec<RecordBatch>> {
    let mut columns = Vec::with_capacity(batches.len());
    let mut rows = Vec::new();
    let mut offset = 0;
    for batch in batches {
        column(batch, "height")?;
        column(batch, "stride")?;
        let data = binary_values(column(batch, "data")?)?;
        let formats = string_values(column(batch, "format")?)?;
        let first = rows.len();
        for (row, format) in formats.iter().enumerate() {
            if *format != Some("png") {
                continue;
            }
            let Some(value) = data[row] else {
                return Err(Error::invalid_argument(format!(
                    "row {}: 'data' must not be null",
                    offset + row
                )));
            };
            rows.push((offset + row, value));
        }
        check_decoded(&rows[first..])?;
        offset += batch.num_rows();
        columns.push((data, formats));
    }
    let decoded = decode_rows(&rows)?;
    let mut changed = rows.iter().map(|(row, _)| *row).zip(decoded).peekable();
    let mut offset = 0;
    let mut out = Vec::with_capacity(batches.len());
    for (batch, (data, formats)) in batches.iter().zip(&columns) {
        let end = offset + batch.num_rows();
        let mut local = Vec::new();
        let mut values = Vec::new();
        while let Some((row, value)) = changed.next_if(|(row, _)| *row < end) {
            local.push(row - offset);
            values.push(value);
        }
        out.push(if local.is_empty() && plain(batch)? {
            batch.clone()
        } else {
            replace_rows(batch, data, formats, &local, &values, "raw")?
        });
        offset = end;
    }
    Ok(out)
}

fn replace_rows(
    batch: &RecordBatch,
    data: &[Option<&[u8]>],
    formats: &[Option<&str>],
    changed: &[usize],
    values: &[Vec<u8>],
    format: &str,
) -> Result<RecordBatch> {
    let rows = batch.num_rows();
    let mut changed = changed.iter().copied().zip(values).peekable();
    let mut new_data = Vec::with_capacity(rows);
    let mut new_formats = Vec::with_capacity(rows);
    for row in 0..rows {
        if let Some((_, value)) = changed.next_if(|&(changed_row, _)| changed_row == row) {
            new_data.push(Some(value.as_slice()));
            new_formats.push(Some(format));
        } else {
            new_data.push(data[row]);
            new_formats.push(formats[row]);
        }
    }
    let message = if format == "png" { ENCODED } else { DECODED };
    let new_data: ArrayRef = Arc::new(binary_column(new_data.iter().copied(), message)?);
    let new_formats: ArrayRef = Arc::new(StringArray::from(new_formats));
    let schema = batch.schema();
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut columns = Vec::with_capacity(schema.fields().len());
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        let (data_type, column) = match field.name().as_str() {
            "data" => (DataType::Binary, new_data.clone()),
            "format" => (DataType::Utf8, new_formats.clone()),
            _ => (field.data_type().clone(), column.clone()),
        };
        fields.push(Field::clone(field).with_data_type(data_type));
        columns.push(column);
    }
    let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    RecordBatch::try_new(schema, columns)
        .map_err(|e| Error::invalid_argument(format!("cannot build the image batch: {e}")))
}

fn plain(batch: &RecordBatch) -> Result<bool> {
    Ok(column(batch, "data")?.data_type() == &DataType::Binary
        && column(batch, "format")?.data_type() == &DataType::Utf8)
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef> {
    batch
        .column_by_name(name)
        .ok_or_else(|| Error::invalid_argument(format!("batch has no '{name}' column")))
}

fn wrong_type(column: &ArrayRef, expected: &str) -> Error {
    Error::invalid_argument(format!(
        "column of type {} where {expected} was expected",
        column.data_type()
    ))
}

fn binary_values(column: &ArrayRef) -> Result<Vec<Option<&[u8]>>> {
    Ok(match column.data_type() {
        DataType::Binary => column.as_binary::<i32>().iter().collect(),
        DataType::LargeBinary => column.as_binary::<i64>().iter().collect(),
        DataType::BinaryView => column.as_binary_view().iter().collect(),
        _ => return Err(wrong_type(column, "binary")),
    })
}

fn string_values(column: &ArrayRef) -> Result<Vec<Option<&str>>> {
    Ok(match column.data_type() {
        DataType::Utf8 => column.as_string::<i32>().iter().collect(),
        DataType::LargeUtf8 => column.as_string::<i64>().iter().collect(),
        DataType::Utf8View => column.as_string_view().iter().collect(),
        _ => return Err(wrong_type(column, "string")),
    })
}

fn int32_values(column: &ArrayRef) -> Result<Vec<Option<i32>>> {
    match column.as_primitive_opt::<Int32Type>() {
        Some(values) => Ok(values.iter().collect()),
        None => Err(wrong_type(column, "int32")),
    }
}

#[allow(clippy::needless_pass_by_value, reason = "it is passed to map_err")]
fn failed(e: EncodingError) -> Error {
    Error::invalid_argument(format!("png encoding failed: {e}"))
}

#[allow(clippy::needless_pass_by_value, reason = "it is passed to map_err")]
fn decode_failed(e: DecodingError) -> Error {
    Error::invalid_argument(format!("png decoding failed: {e}"))
}

#[cfg(test)]
mod tests {
    use arrow_array::Array;
    use mosaico_core::ErrorKind;

    use super::*;

    fn decode(bytes: &[u8]) -> (u32, u32, Vec<u8>) {
        let mut reader = png::Decoder::new(std::io::Cursor::new(bytes))
            .read_info()
            .unwrap();
        let mut out = vec![0; reader.output_buffer_size().unwrap()];
        let info = reader.next_frame(&mut out).unwrap();
        assert_eq!(info.color_type, ColorType::Grayscale);
        assert_eq!(info.bit_depth, BitDepth::Eight);
        out.truncate(info.buffer_size());
        (info.height, info.width, out)
    }

    fn image(height: u32, stride: u32, seed: u32) -> Vec<u8> {
        (0..height * stride)
            .map(|i| ((i % stride) / 3 + (i / stride) / 2 + seed * 7) as u8)
            .collect()
    }

    #[test]
    fn wide_grayscale_roundtrip() {
        let data = image(48, 64 * 3, 1);
        let encoded = encode_png(Pixels {
            data: &data,
            height: 48,
            stride: 192,
        })
        .unwrap();
        assert!(encoded.len() < data.len());
        assert_eq!(decode(&encoded), (48, 192, data));
    }

    #[test]
    fn column_keeps_order() {
        let images: Vec<Vec<u8>> = (0..17).map(|seed| image(20, 30, seed)).collect();
        let pixels: Vec<Pixels> = images
            .iter()
            .map(|data| Pixels {
                data,
                height: 20,
                stride: 30,
            })
            .collect();
        let column = encode_png_column(&pixels).unwrap();
        assert_eq!(column.len(), images.len());
        for (row, data) in images.iter().enumerate() {
            assert_eq!(decode(column.value(row)).2, *data);
        }
    }

    #[test]
    fn batch_encodes_only_raw_rows() {
        let images: Vec<Vec<u8>> = (0..3).map(|seed| image(4, 6, seed)).collect();
        let data: ArrayRef = Arc::new(arrow_array::BinaryViewArray::from_iter_values(
            images.iter().map(Vec::as_slice),
        ));
        let format: ArrayRef = Arc::new(StringArray::from(vec!["raw", "jpeg", "raw"]));
        let size: ArrayRef = Arc::new(arrow_array::Int32Array::from(vec![4, 1, 4]));
        let stride: ArrayRef = Arc::new(arrow_array::Int32Array::from(vec![6, 1, 6]));
        let batch = RecordBatch::try_from_iter([
            ("data", data),
            ("format", format),
            ("height", size),
            ("stride", stride),
        ])
        .unwrap();
        let encoded = encode_png_batch(&batch).unwrap();
        let data = encoded.column(0).as_binary::<i32>();
        let format = encoded.column(1).as_string::<i32>();
        assert_eq!(
            format.iter().collect::<Vec<_>>(),
            [Some("png"), Some("jpeg"), Some("png")]
        );
        assert_eq!(decode(data.value(0)).2, images[0]);
        assert_eq!(data.value(1), images[1].as_slice());
        assert_eq!(decode(data.value(2)).2, images[2]);
        assert_eq!(encoded.schema().field(0).data_type(), &DataType::Binary);
    }

    #[test]
    fn batch_keeps_empty_images() {
        let frame = image(4, 6, 1);
        let data: ArrayRef = Arc::new(BinaryArray::from_iter_values([
            &[][..],
            frame.as_slice(),
            &[][..],
        ]));
        let format: ArrayRef = Arc::new(StringArray::from(vec!["raw"; 3]));
        let height: ArrayRef = Arc::new(arrow_array::Int32Array::from(vec![0, 4, 3]));
        let stride: ArrayRef = Arc::new(arrow_array::Int32Array::from(vec![0, 6, 0]));
        let batch = RecordBatch::try_from_iter([
            ("data", data),
            ("format", format),
            ("height", height),
            ("stride", stride),
        ])
        .unwrap();
        let encoded = encode_png_batch(&batch).unwrap();
        let format = encoded.column(1).as_string::<i32>();
        assert_eq!(
            format.iter().collect::<Vec<_>>(),
            [Some("raw"), Some("png"), Some("raw")]
        );
        let data = encoded.column(0).as_binary::<i32>();
        assert!(data.value(0).is_empty() && data.value(2).is_empty());
        assert_eq!(decode(data.value(1)).2, frame);
    }

    #[test]
    fn decode_needs_image_columns() {
        let png = encode_png(Pixels {
            data: &image(4, 6, 2),
            height: 4,
            stride: 6,
        })
        .unwrap();
        let data: ArrayRef = Arc::new(BinaryArray::from_iter_values([png.as_slice()]));
        let format: ArrayRef = Arc::new(StringArray::from(vec!["png"]));
        let batch = RecordBatch::try_from_iter([("data", data), ("format", format)]).unwrap();
        let single = decode_png_batch(&batch).unwrap_err();
        let many = decode_png_batches(std::slice::from_ref(&batch)).unwrap_err();
        for error in [single, many] {
            assert_eq!(error.kind(), ErrorKind::InvalidArgument);
            assert!(error.to_string().contains("height"), "{error}");
        }
    }

    #[test]
    fn decode_roundtrip() {
        let data = image(48, 192, 3);
        let encoded = encode_png(Pixels {
            data: &data,
            height: 48,
            stride: 192,
        })
        .unwrap();
        assert_eq!(decode_png(&encoded).unwrap(), data);
        let column = decode_png_column(&[encoded.as_slice(), encoded.as_slice()]).unwrap();
        assert_eq!(column.value(1), data.as_slice());
        assert_eq!(
            decode_png(b"not a png").unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
    }

    #[test]
    fn batch_decodes_only_png_rows() {
        let images: Vec<Vec<u8>> = (0..3).map(|seed| image(4, 6, seed)).collect();
        let data: ArrayRef = Arc::new(BinaryArray::from_iter_values(
            images.iter().map(Vec::as_slice),
        ));
        let format: ArrayRef = Arc::new(StringArray::from(vec!["raw", "jpeg", "raw"]));
        let size: ArrayRef = Arc::new(arrow_array::Int32Array::from(vec![4, 1, 4]));
        let stride: ArrayRef = Arc::new(arrow_array::Int32Array::from(vec![6, 1, 6]));
        let batch = RecordBatch::try_from_iter([
            ("data", data),
            ("format", format),
            ("height", size),
            ("stride", stride),
        ])
        .unwrap();
        let decoded = decode_png_batch(&encode_png_batch(&batch).unwrap()).unwrap();
        assert_eq!(
            decoded.column(0).as_binary::<i32>(),
            batch.column(0).as_binary::<i32>()
        );
        assert_eq!(
            decoded
                .column(1)
                .as_string::<i32>()
                .iter()
                .collect::<Vec<_>>(),
            [Some("raw"), Some("jpeg"), Some("raw")]
        );
    }

    fn encoded(color: ColorType, depth: BitDepth, width: u32, data: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut encoder = Encoder::new(&mut out, width, 1);
        encoder.set_color(color);
        encoder.set_depth(depth);
        if color == ColorType::Indexed {
            encoder.set_palette(vec![0; 16 * 3]);
        }
        let mut writer = encoder.write_header().unwrap();
        writer.write_image_data(data).unwrap();
        writer.finish().unwrap();
        out
    }

    #[test]
    fn decode_depths_like_pillow() {
        let gray2 = encoded(ColorType::Grayscale, BitDepth::Two, 4, &[0b00_01_10_11]);
        assert_eq!(decode_png(&gray2).unwrap(), [0, 85, 170, 255]);
        let indexed4 = encoded(ColorType::Indexed, BitDepth::Four, 3, &[0x1f, 0x70]);
        assert_eq!(decode_png(&indexed4).unwrap(), [1, 15, 7]);
        let rgb16 = encoded(ColorType::Rgb, BitDepth::Sixteen, 1, &[1, 2, 3, 4, 5, 6]);
        assert_eq!(decode_png(&rgb16).unwrap(), [1, 3, 5]);
        let gray_alpha16 = encoded(
            ColorType::GrayscaleAlpha,
            BitDepth::Sixteen,
            1,
            &[9, 8, 7, 6],
        );
        assert_eq!(decode_png(&gray_alpha16).unwrap(), [9, 9, 9, 7]);
        let gray16 = encoded(ColorType::Grayscale, BitDepth::Sixteen, 1, &[1, 2]);
        assert_eq!(decode_png(&gray16).unwrap(), 0x0102u16.to_le_bytes());
    }

    fn crc32(bytes: &[u8]) -> u32 {
        let mut crc = !0u32;
        for &byte in bytes {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                crc = if crc & 1 == 1 {
                    (crc >> 1) ^ 0xEDB8_8320
                } else {
                    crc >> 1
                };
            }
        }
        !crc
    }

    fn header_only(width: u32, height: u32, depth: u8, color: u8) -> Vec<u8> {
        let mut out = vec![137, 80, 78, 71, 13, 10, 26, 10];
        let mut chunk = |kind: &[u8], body: &[u8]| {
            out.extend((body.len() as u32).to_be_bytes());
            let start = out.len();
            out.extend(kind);
            out.extend(body);
            let crc = crc32(&out[start..]);
            out.extend(crc.to_be_bytes());
        };
        let mut header = Vec::new();
        header.extend(width.to_be_bytes());
        header.extend(height.to_be_bytes());
        header.extend([depth, color, 0, 0, 0]);
        chunk(b"IHDR", &header);
        chunk(b"IDAT", &[0x78, 0x9c, 0x63, 0, 0, 0, 1, 0, 1]);
        chunk(b"IEND", &[]);
        out
    }

    #[test]
    fn rejects_huge_images() {
        let sizes = [
            (1 << 20, i32::MAX as u32, 16, 6),
            (65536, 65536, 8, 6),
            (65536, 65536, 1, 0),
            (20000, 20000, 8, 0),
        ];
        for (width, height, depth, color) in sizes {
            let e = decode_png(&header_only(width, height, depth, color)).unwrap_err();
            assert_eq!(e.kind(), ErrorKind::InvalidArgument);
            assert!(e.to_string().contains("too large"), "{e}");
        }
    }

    #[test]
    fn decoded_total_checked_first() {
        let frame = header_only(12000, 12000, 8, 0);
        let rows: Vec<&[u8]> = vec![frame.as_slice(); 15];
        let e = decode_png_column(&rows).unwrap_err();
        assert!(e.to_string().contains("decode fewer rows at a time"), "{e}");
        let data: ArrayRef = Arc::new(BinaryArray::from_iter_values(rows.iter().copied()));
        let format: ArrayRef = Arc::new(StringArray::from(vec!["png"; 15]));
        let size: ArrayRef = Arc::new(arrow_array::Int32Array::from(vec![12000; 15]));
        let batch = RecordBatch::try_from_iter([
            ("data", data),
            ("format", format),
            ("height", size.clone()),
            ("stride", size),
        ])
        .unwrap();
        let e = decode_png_batch(&batch).unwrap_err();
        assert!(e.to_string().contains("decode fewer rows at a time"), "{e}");
    }

    #[test]
    fn batch_types_uniform() {
        let data: ArrayRef = Arc::new(arrow_array::BinaryViewArray::from_iter_values([b"x"]));
        let format: ArrayRef = Arc::new(arrow_array::StringViewArray::from_iter_values(["jpeg"]));
        let size: ArrayRef = Arc::new(arrow_array::Int32Array::from(vec![1]));
        let batch = RecordBatch::try_from_iter([
            ("data", data),
            ("format", format),
            ("height", size.clone()),
            ("stride", size),
        ])
        .unwrap();
        for out in [
            encode_png_batch(&batch).unwrap(),
            decode_png_batch(&batch).unwrap(),
        ] {
            assert_eq!(out.column(0).data_type(), &DataType::Binary);
            assert_eq!(out.column(1).data_type(), &DataType::Utf8);
        }
    }

    #[test]
    fn encode_size_limit() {
        let data = vec![0; MAX_PIXELS + 1];
        let e = encode_png(Pixels {
            data: &data,
            height: 1,
            stride: data.len() as u32,
        })
        .map(drop)
        .unwrap_err();
        assert_eq!(e.kind(), ErrorKind::InvalidArgument);
        assert!(e.to_string().contains("too large"), "{e}");
    }

    #[test]
    fn rejects_size_mismatch() {
        let data = image(4, 10, 0);
        for (height, stride) in [(4, 11), (0, 10), (4, 0)] {
            let e = encode_png(Pixels {
                data: &data,
                height,
                stride,
            })
            .unwrap_err();
            assert_eq!(e.kind(), ErrorKind::InvalidArgument);
        }
        let pixels = [
            Pixels {
                data: &data,
                height: 4,
                stride: 10,
            },
            Pixels {
                data: &data,
                height: 5,
                stride: 10,
            },
        ];
        assert!(encode_png_column(&pixels).is_err());
    }
}
