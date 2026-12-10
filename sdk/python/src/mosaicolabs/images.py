"""
PNG Codec Module.

This module exposes the codec behind the `png` format of
[`Image`][mosaicolabs.models.sensors.Image]: the raw image buffer stored as an
8-bit grayscale PNG whose width is the row stride and whose height is the image
height, so every byte of the original memory is kept losslessly (the "Wide
Grayscale" layout of [`Image.from_linear_pixels`][mosaicolabs.models.sensors.Image.from_linear_pixels]).

The codec runs in Rust without holding the GIL. The column and batch forms encode
and decode their rows in parallel on all cores; the `MOSAICO_PNG_THREADS`
environment variable limits the number of threads.

Decoding gives the same bytes as Pillow for every PNG type (low bit depths are
expanded to one byte per pixel, 16-bit color to 8 bits). An invalid PNG, an image
above Pillow's size limit (178,956,970 pixels) or a column above what a binary
column can hold raises [`InvalidArgumentError`][mosaicolabs.errors.InvalidArgumentError]
before anything is allocated.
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

    Args:
        data (PixelData): The raw image bytes, `height * stride` of them. Any buffer
            but `bytes` (a `bytearray`, a `memoryview`, a numpy array) is copied
            first, in C order.
        height (int): Image height, in rows.
        stride (int): Row stride, in bytes.

    Returns:
        bytes: The encoded PNG.

    Raises:
        InvalidArgumentError: If `data` is not a buffer, if its size is not
            `height * stride`, or if `height` or `stride` is outside 0-4,294,967,295.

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
        InvalidArgumentError: If an image cannot be encoded (the message names its
            row), or if the encoded images do not fit in a binary column.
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
        InvalidArgumentError: If an image is not a valid PNG (the message names its
            row), or if the decoded images do not fit in a binary column. The total
            size is checked before any image is decoded.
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
        pa.RecordBatch: A new batch, with plain `binary` and `string` columns whatever
            the input, so tables of these batches can be concatenated.

    Raises:
        InvalidArgumentError: If the batch lacks `height` or `stride`, or a row cannot
            be encoded.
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
        pa.RecordBatch: A new batch, with plain `binary` and `string` columns whatever
            the input.

    Raises:
        InvalidArgumentError: If the batch lacks `height` or `stride`, if a row is not
            a valid PNG, or if the decoded rows do not fit in a binary column. The
            total size is checked before any row is decoded.
    """
    return pa.record_batch(_core.decode_png_batch(batch))


def decode_png_batches(batches: Iterable[pa.RecordBatch]) -> List[pa.RecordBatch]:
    """
    Decodes the PNG rows of many `Image` record batches, all rows in parallel.

    The server sends images a row or two per batch, so decoding the batches of a
    whole read together is much faster than one batch at a time.

    Args:
        batches (Iterable[pa.RecordBatch]): The `Image` batches, for example
            `table.to_batches()` of [`TopicHandler.to_arrow`][mosaicolabs.handlers.TopicHandler.to_arrow].

    Returns:
        List[pa.RecordBatch]: One decoded batch per input batch, in the same order.

    Raises:
        InvalidArgumentError: As [`decode_png_batch`][mosaicolabs.images.decode_png_batch].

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
