"""
PNG Codec Module.

This module exposes the codec behind the `png` format of
[`Image`][mosaicolabs.models.sensors.Image]: the raw image buffer stored as an
8-bit grayscale PNG whose width is the row stride and whose height is the image
height, so every byte of the original memory is kept losslessly (the "Wide
Grayscale" layout of [`Image.from_linear_pixels`][mosaicolabs.models.sensors.Image.from_linear_pixels]).

The codec releases the GIL while it works, so other Python threads keep running.
The column and batch functions encode and decode their rows in parallel, by
default on one thread per logical CPU available to the process. The
`MOSAICO_PNG_THREADS` environment variable, set to a positive integer, sets the
number of threads instead. It is read once per process, the first time rows are
encoded or decoded in parallel, so set it before that. If it is set to anything
but a positive integer, the column and batch functions raise
[`InvalidArgumentError`][mosaicolabs.errors.InvalidArgumentError].

Decoding a PNG made by these functions gives back exactly the bytes that were
encoded. Any other PNG gives the same pixel values as Pillow:

- bit depths below 8 are expanded to one byte per pixel (grayscale scaled to 0-255);
- palette images give their palette indices;
- 8-bit images are unchanged;
- 16-bit grayscale stays 16-bit (little-endian);
- 16-bit RGB and RGBA are reduced to 8 bits per sample;
- 16-bit grayscale with alpha becomes 8-bit RGBA.

Decoding raises [`InvalidArgumentError`][mosaicolabs.errors.InvalidArgumentError]
for an invalid PNG, for an image above Pillow's size limit (178,956,970 pixels),
and when the decoded images of one column or batch would take more than
2,147,483,647 bytes, the most an Arrow binary column holds. The size limits are
checked from the PNG headers, before the memory for each image is allocated.
Encoding raises it for a buffer of more than 178,956,970 bytes, because its PNG
could not be decoded.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Iterable, List, Tuple, TypeGuard, Union, cast

import pyarrow as pa
from typing_extensions import Buffer

from mosaicolabs import _core
from mosaicolabs.errors import InvalidArgumentError
from mosaicolabs.models.core.internal.helpers import _int64_arg

if TYPE_CHECKING:
    import numpy as np

PixelData = Union[Buffer, "np.ndarray[Any, Any]"]

__all__ = [
    "decode_png",
    "decode_png_batch",
    "decode_png_batches",
    "decode_png_column",
    "encode_png",
    "encode_png_batch",
    "encode_png_column",
]


def _is_buffer(data: object) -> TypeGuard[Buffer]:
    if isinstance(data, Buffer):
        return True
    try:
        memoryview(cast(Buffer, data)).release()
    except TypeError:
        return False
    except (ValueError, BufferError):
        pass
    return True


def _pixel_bytes(data: PixelData) -> bytes:
    if isinstance(data, bytes):
        return data
    try:
        return memoryview(cast(Buffer, data)).tobytes()
    except (TypeError, ValueError, BufferError) as e:
        raise InvalidArgumentError(f"image data must be a buffer: {e}") from e


def _values(images: Union[pa.Array, pa.ChunkedArray, Iterable[Any]]) -> Iterable[Any]:
    if isinstance(images, (pa.Array, pa.ChunkedArray)):
        return images.to_pylist()
    return images


def encode_png(data: PixelData, height: int, stride: int) -> bytes:
    """
    Encodes a raw image buffer as a PNG.

    The PNG is an 8-bit grayscale image `stride` pixels wide and `height` pixels
    tall, and [`decode_png`][mosaicolabs.images.decode_png] gives back exactly the
    bytes of `data` from it.

    Args:
        data (PixelData): The raw image bytes, `height * stride` of them. Any buffer
            but `bytes` (a `bytearray`, a `memoryview`, a numpy array) is copied
            first, in C order.
        height (int): Image height, in rows.
        stride (int): Row stride, in bytes.

    Returns:
        bytes: The encoded PNG.

    Raises:
        InvalidArgumentError: If `data` is not a buffer, if `height` or `stride` is
            not an integer between 1 and 4,294,967,295 (an empty image cannot be
            encoded), if the size of `data` is not `height * stride`, or if it is
            above 178,956,970 bytes, the most that `decode_png` accepts.

    Example:
        ```python
        from mosaicolabs.images import decode_png, encode_png

        raw = bytes(range(12))
        png = encode_png(raw, height=3, stride=4)
        assert decode_png(png) == raw
        ```
    """
    return _core.encode_png(
        _pixel_bytes(data), _int64_arg("height", height), _int64_arg("stride", stride)
    )


def decode_png(data: PixelData) -> bytes:
    """
    Decodes a PNG back to the raw image bytes.

    Args:
        data (PixelData): The PNG bytes. Any buffer but `bytes` is copied first.

    Returns:
        bytes: The raw image bytes, row after row.

    Raises:
        InvalidArgumentError: If `data` is not a buffer or not a valid PNG, or if the
            image is above Pillow's size limit.
    """
    return _core.decode_png(_pixel_bytes(data))


def encode_png_column(
    images: Iterable[Tuple[PixelData, int, int]],
) -> pa.BinaryArray:
    """
    Encodes many raw image buffers as PNGs, in parallel.

    Args:
        images (Iterable[Tuple[PixelData, int, int]]): One `(data, height, stride)`
            tuple per image, as the arguments of [`encode_png`][mosaicolabs.images.encode_png].

    Returns:
        pa.BinaryArray: The encoded PNGs, in the order given.

    Raises:
        InvalidArgumentError: If an image cannot be encoded (for an empty image, or
            data that is too large or of the wrong size, the message names its row),
            or if the encoded images together take more than 2,147,483,647 bytes, the
            most an Arrow binary column holds: encode fewer images per call.
    """
    rows = [
        (_pixel_bytes(data), _int64_arg("height", height), _int64_arg("stride", stride))
        for data, height, stride in images
    ]
    return cast(
        pa.BinaryArray, pa.record_batch(_core.encode_png_column(rows)).column(0)
    )


def decode_png_column(
    images: Union[pa.Array, pa.ChunkedArray, Iterable[PixelData]],
) -> pa.BinaryArray:
    """
    Decodes many PNGs back to raw image bytes, in parallel.

    Args:
        images (Union[pa.Array, pa.ChunkedArray, Iterable[PixelData]]): The PNG
            bytes: a binary Arrow array, or one buffer per image.

    Returns:
        pa.BinaryArray: The raw image bytes, in the order given.

    Raises:
        InvalidArgumentError: If an image is not a valid PNG or is above Pillow's
            size limit (the message names its row), or if the decoded images
            together would take more than 2,147,483,647 bytes, the most an Arrow
            binary column holds: decode fewer images per call. The headers and the
            total size are checked before any image is decoded.
    """
    rows = [_pixel_bytes(image) for image in _values(images)]
    return cast(
        pa.BinaryArray, pa.record_batch(_core.decode_png_column(rows)).column(0)
    )


def encode_png_batch(batch: pa.RecordBatch) -> pa.RecordBatch:
    """
    Encodes the raw rows of an `Image` record batch as PNG.

    The batch has the columns of [`Image`][mosaicolabs.models.sensors.Image], at
    least `data`, `format`, `height` and `stride`. Every `raw` row that is not empty
    is encoded and marked `png`; the other rows are kept as they are.

    Args:
        batch (pa.RecordBatch): The `Image` batch.

    Returns:
        pa.RecordBatch: A new batch with the same columns. `data` is always `binary`
            and `format` always `string`, even when the input uses large or view
            types (as the tables of
            [`TopicHandler.to_arrow()`][mosaicolabs.handlers.TopicHandler.to_arrow]
            do), so the batches can be concatenated into one table.

    Raises:
        InvalidArgumentError: If the batch lacks one of the `data`, `format`,
            `height` and `stride` columns, or one of them has the wrong type:
            `data` must be binary, `format` a string, and `height` and `stride`
            int32 (pyarrow makes a column of Python integers int64 unless you give
            the type). Also if a `raw` row has a null `data`, `height` or `stride`,
            or a negative `height` or `stride`; if a row cannot be encoded (the
            message names its row); or if the encoded `data` column would take more
            than 2,147,483,647 bytes.
    """
    return pa.record_batch(_core.encode_png_batch(batch))


def decode_png_batch(batch: pa.RecordBatch) -> pa.RecordBatch:
    """
    Decodes the PNG rows of an `Image` record batch back to raw bytes.

    Every `png` row is decoded and marked `raw`; the other rows are kept as they are.

    Args:
        batch (pa.RecordBatch): The `Image` batch, with its `height` and `stride`
            columns.

    Returns:
        pa.RecordBatch: A new batch with the same columns. `data` is always `binary`
            and `format` always `string`, even when the input uses large or view
            types (as the tables of
            [`TopicHandler.to_arrow()`][mosaicolabs.handlers.TopicHandler.to_arrow]
            do), so the batches can be concatenated into one table.

    Raises:
        InvalidArgumentError: If the batch lacks one of the `data`, `format`,
            `height` and `stride` columns, or if `data` is not binary or `format`
            not a string. Also if a `png` row has a null `data`, is not a valid PNG
            or is above Pillow's size limit (the message names its row), or if the
            decoded `data` column would take more than 2,147,483,647 bytes. The
            headers and the total size are checked before any row is decoded.
    """
    return pa.record_batch(_core.decode_png_batch(batch))


def decode_png_batches(batches: Iterable[pa.RecordBatch]) -> List[pa.RecordBatch]:
    """
    Decodes the PNG rows of many `Image` record batches, all rows in parallel.

    Batches read from an image topic often hold only a few rows each. Decoding the
    batches of a whole read together, with all their rows in parallel, is therefore
    faster than calling
    [`decode_png_batch`][mosaicolabs.images.decode_png_batch] on each one.

    Args:
        batches (Iterable[pa.RecordBatch]): The `Image` batches, for example
            `table.to_batches()` of [`TopicHandler.to_arrow`][mosaicolabs.handlers.TopicHandler.to_arrow].

    Returns:
        List[pa.RecordBatch]: One decoded batch per input batch, in the same order.

    Raises:
        InvalidArgumentError: As
            [`decode_png_batch`][mosaicolabs.images.decode_png_batch], if any of
            the batches fails. The rows named in the messages are counted across
            all the batches, in order.

    Example:
        ```python
        import pyarrow as pa

        from mosaicolabs import MosaicoClient
        from mosaicolabs.images import decode_png_batches

        with MosaicoClient.connect("localhost", 6726) as client:
            topic = client.topic_handler("example_sequence", "/front/camera/image_raw")
            table = topic.to_arrow()
            raw = pa.Table.from_batches(decode_png_batches(table.to_batches()))
        ```
    """
    return [pa.record_batch(b) for b in _core.decode_png_batches(list(batches))]
