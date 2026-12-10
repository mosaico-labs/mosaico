"""
Read-only Views of Ontology Rows.

A message read from a streamer holds in `msg.data` a view of its row, not the
ontology object. A view has the fields of the ontology class and reads each one from
the Arrow columns of its batch only when the field is accessed.
[`Message.get_data()`][mosaicolabs.models.core.Message.get_data] builds the
ontology object from the same row.

This module defines the views written by hand for
[`IMU`][mosaicolabs.models.sensors.IMU],
[`Image`][mosaicolabs.models.sensors.Image] and
[`CompressedImage`][mosaicolabs.models.sensors.CompressedImage], and for the nested
[`Header`][mosaicolabs.models.data.Header], [`Time`][mosaicolabs.models.data.time.Time],
[`Vector3d`][mosaicolabs.models.data.Vector3d] and
[`Quaternion`][mosaicolabs.models.data.Quaternion]. Every other ontology class gets
a view class built at runtime from its schema, with the same access.

Scope limits of a view:

- It is not an instance of the model: `isinstance(msg.data, IMU)` is false.
- It has the fields of the model but not its methods (`model_dump`,
  `to_pillow`, ...): call them on `msg.get_data()`. `TimeView` is the exception, with
  the time conversions of `Time`.
- It has no `==`: compare the objects of `msg.get_data()`.
- A required field that is null raises
  [`SchemaError`][mosaicolabs.errors.SchemaError] when it is read.
- It keeps the columns of its batch in memory as long as it is referenced: store the
  objects of `get_data()` to keep rows.

Printing a view shows its fields, binary fields as their length. Views are built by
the streamers: do not build them by hand.
"""

from __future__ import annotations

import datetime
from typing import TYPE_CHECKING, Any, Optional, Tuple, cast, final

from mosaicolabs.handlers.internal.columns import (
    _bytes,
    _child,
    _null,
    _read_format,
    _required,
    _View,
)
from mosaicolabs.models.data import Header, Quaternion, Time, Vector3d
from mosaicolabs.models.sensors import IMU, CompressedImage, Image, ImageFormat

if TYPE_CHECKING:
    from mosaicolabs.handlers.internal.columns import Columns


@final
class TimeView(_View):
    """
    Read-only view of a [`Time`][mosaicolabs.models.data.time.Time] in a row.

    It is the view of a nested time (`msg.data.header.timestamp`) and of the data of
    a `Time` topic. Unlike the other views it has the conversions of `Time`,
    computed by the methods of `Time` itself.
    """

    __slots__ = ("_c", "_i")
    _FIELDS = tuple(Time.model_fields)

    def __init__(self, columns: Columns, row: int) -> None:
        """
        Internal constructor: views are built by the streamers.

        Args:
            columns (Columns): The columns of the batch that holds the row.
            row (int): The index of the row in the batch.
        """
        self._c = columns
        self._i = row

    @property
    def seconds(self) -> int:
        """
        Seconds since the epoch (Unix time) or since the process start (clock time).

        Returns:
            int: The seconds of the time.

        Raises:
            SchemaError: If the field is null.
        """
        value = self._c.seconds[self._i]
        if value is None:
            raise _null(self._c, "seconds", self._i)
        return value

    @property
    def nanoseconds(self) -> int:
        """
        Nanoseconds within the second, from 0 to 999,999,999.

        Returns:
            int: The nanoseconds of the time.

        Raises:
            SchemaError: If the field is null.
        """
        value = self._c.nanoseconds[self._i]
        if value is None:
            raise _null(self._c, "nanoseconds", self._i)
        return value

    def to_float(self) -> float:
        """
        Converts the time to seconds, as a float.

        The result is the one of
        [`Time.to_float()`][mosaicolabs.models.data.time.Time.to_float]: a 64-bit float may
        lose the nanosecond precision.

        Returns:
            float: The total seconds.

        Raises:
            SchemaError: If `seconds` or `nanoseconds` is null.
        """
        return Time.to_float(cast(Any, self))

    def to_nanoseconds(self) -> int:
        """
        Converts the time to a total of nanoseconds, with full precision.

        Returns:
            int: The total nanoseconds.

        Raises:
            SchemaError: If `seconds` or `nanoseconds` is null.
        """
        return Time.to_nanoseconds(cast(Any, self))

    def to_milliseconds(self) -> int:
        """
        Converts the time to a total of milliseconds.

        Returns:
            int: The total milliseconds, as
                [`Time.to_milliseconds()`][mosaicolabs.models.data.time.Time.to_milliseconds]
                computes them.

        Raises:
            SchemaError: If `seconds` or `nanoseconds` is null.
        """
        return Time.to_milliseconds(cast(Any, self))

    def to_datetime(self) -> datetime.datetime:
        """
        Converts the time to a UTC `datetime`.

        The conversion goes through a float, as in
        [`Time.to_datetime()`][mosaicolabs.models.data.time.Time.to_datetime]: a `datetime`
        keeps microseconds, so the nanoseconds below them are lost.

        Returns:
            datetime.datetime: The time as a UTC `datetime`.

        Raises:
            SchemaError: If `seconds` or `nanoseconds` is null.
        """
        return Time.to_datetime(cast(Any, self))


@final
class HeaderView(_View):
    """
    Read-only view of a [`Header`][mosaicolabs.models.data.Header] in a row.

    Every field of a header is optional, so none of them raises when it is null.
    """

    __slots__ = ("_c", "_i")
    _FIELDS = tuple(Header.model_fields)

    def __init__(self, columns: Columns, row: int) -> None:
        """
        Internal constructor: views are built by the streamers.

        Args:
            columns (Columns): The columns of the batch that holds the row.
            row (int): The index of the row in the batch.
        """
        self._c = columns
        self._i = row

    @property
    def timestamp(self) -> Optional[TimeView]:
        """
        The time of the header, as a view.

        Returns:
            Optional[TimeView]: The view of the time, or `None` when it is null.
        """
        c = _child(self._c, "timestamp", self._i)
        return None if c is None else TimeView(c, self._i)

    @property
    def frame_id(self) -> Optional[str]:
        """
        The name of the reference frame of the data.

        Returns:
            Optional[str]: The frame name, or `None` when it is null.
        """
        return self._c.frame_id[self._i]

    @property
    def sample_counter(self) -> Optional[int]:
        """
        The counter of the samples processed by the sensor.

        Returns:
            Optional[int]: The counter, or `None` when it is null.
        """
        return self._c.sample_counter[self._i]


class _VectorView(_View):
    """
    Base of [`Vector3dView`][mosaicolabs.handlers.Vector3dView] and
    [`QuaternionView`][mosaicolabs.handlers.QuaternionView].

    It reads the `x`, `y` and `z` components, the header and the covariance.
    """

    __slots__ = ("_c", "_i")

    def __init__(self, columns: Columns, row: int) -> None:
        """
        Internal constructor: views are built by the streamers.

        Args:
            columns (Columns): The columns of the batch that holds the row.
            row (int): The index of the row in the batch.
        """
        self._c = columns
        self._i = row

    @property
    def x(self) -> float:
        """
        The X component.

        Returns:
            float: The X component.

        Raises:
            SchemaError: If the field is null.
        """
        value = self._c.x[self._i]
        if value is None:
            raise _null(self._c, "x", self._i)
        return value

    @property
    def y(self) -> float:
        """
        The Y component.

        Returns:
            float: The Y component.

        Raises:
            SchemaError: If the field is null.
        """
        value = self._c.y[self._i]
        if value is None:
            raise _null(self._c, "y", self._i)
        return value

    @property
    def z(self) -> float:
        """
        The Z component.

        Returns:
            float: The Z component.

        Raises:
            SchemaError: If the field is null.
        """
        value = self._c.z[self._i]
        if value is None:
            raise _null(self._c, "z", self._i)
        return value

    @property
    def header(self) -> Optional[HeaderView]:
        """
        The header of the value, as a view.

        Returns:
            Optional[HeaderView]: The view of the header, or `None` when it is null.
        """
        c = _child(self._c, "header", self._i)
        return None if c is None else HeaderView(c, self._i)

    @property
    def covariance(self) -> Optional[Tuple[float, ...]]:
        """
        The flattened covariance matrix, as a tuple.

        Returns:
            Optional[Tuple[float, ...]]: The items of the matrix, or `None` when the
                field is null.

        Raises:
            SchemaError: If an item of the matrix is null.
        """
        value = self._c.covariance[self._i]
        if value is not None and None in value:
            raise _null(self._c, "covariance", self._i)
        return value

    @property
    def covariance_type(self) -> Optional[int]:
        """
        The kind of the covariance matrix, as its enum value.

        Returns:
            Optional[int]: The kind of the matrix, or `None` when it is null.
        """
        return self._c.covariance_type[self._i]


@final
class Vector3dView(_VectorView):
    """
    Read-only view of a [`Vector3d`][mosaicolabs.models.data.Vector3d] in a row.

    It has `x`, `y` and `z`, plus the optional `header`, `covariance` and
    `covariance_type`.
    """

    __slots__ = ()
    _FIELDS = tuple(Vector3d.model_fields)


@final
class QuaternionView(_VectorView):
    """
    Read-only view of a [`Quaternion`][mosaicolabs.models.data.Quaternion] in a row.

    It has `x`, `y`, `z` and `w`, plus the optional `header`, `covariance` and
    `covariance_type`.
    """

    __slots__ = ()
    _FIELDS = tuple(Quaternion.model_fields)

    @property
    def w(self) -> float:
        """
        The W component.

        Returns:
            float: The W component.

        Raises:
            SchemaError: If the field is null.
        """
        value = self._c.w[self._i]
        if value is None:
            raise _null(self._c, "w", self._i)
        return value


@final
class IMUView(_View):
    """
    Read-only view of an [`IMU`][mosaicolabs.models.sensors.IMU] row.

    The `msg.data` of a message read from an `IMU` topic.
    [`Message.get_data()`][mosaicolabs.models.core.Message.get_data] builds the
    `IMU` object.
    """

    __slots__ = ("_c", "_i")
    _FIELDS = tuple(IMU.model_fields)

    def __init__(self, columns: Columns, row: int) -> None:
        """
        Internal constructor: views are built by the streamers.

        Args:
            columns (Columns): The columns of the batch that holds the row.
            row (int): The index of the row in the batch.
        """
        self._c = columns
        self._i = row

    @property
    def acceleration(self) -> Vector3dView:
        """
        The linear acceleration, as a view.

        Returns:
            Vector3dView: The view of the acceleration.

        Raises:
            SchemaError: If the field is null.
        """
        c = self._c.acceleration
        if c._valid is not None and not c._valid[self._i]:
            raise _null(self._c, "acceleration", self._i)
        return Vector3dView(c, self._i)

    @property
    def angular_velocity(self) -> Vector3dView:
        """
        The angular velocity, as a view.

        Returns:
            Vector3dView: The view of the angular velocity.

        Raises:
            SchemaError: If the field is null.
        """
        c = self._c.angular_velocity
        if c._valid is not None and not c._valid[self._i]:
            raise _null(self._c, "angular_velocity", self._i)
        return Vector3dView(c, self._i)

    @property
    def orientation(self) -> Optional[QuaternionView]:
        """
        The estimated orientation, as a view.

        Returns:
            Optional[QuaternionView]: The view of the orientation, or `None` when it
                is null.
        """
        c = _child(self._c, "orientation", self._i)
        return None if c is None else QuaternionView(c, self._i)

    @property
    def header(self) -> Optional[HeaderView]:
        """
        The header of the measurement, as a view.

        Returns:
            Optional[HeaderView]: The view of the header, or `None` when it is null.
        """
        c = _child(self._c, "header", self._i)
        return None if c is None else HeaderView(c, self._i)


@final
class ImageView(_View):
    """
    Read-only view of an [`Image`][mosaicolabs.models.sensors.Image] row.

    The `msg.data` of a message read from an `Image` topic. The image methods
    (`to_linear_pixels`, `to_pillow`, ...) are on the object that
    [`Message.get_data()`][mosaicolabs.models.core.Message.get_data] builds.
    """

    __slots__ = ("_c", "_i")
    _FIELDS = tuple(Image.model_fields)
    _BINARY = frozenset({"data"})

    def __init__(self, columns: Columns, row: int) -> None:
        """
        Internal constructor: views are built by the streamers.

        Args:
            columns (Columns): The columns of the batch that holds the row.
            row (int): The index of the row in the batch.
        """
        self._c = columns
        self._i = row

    def _binary_size(self, name: str) -> Optional[int]:
        return self._c._size(name, self._i)

    @property
    def header(self) -> Optional[HeaderView]:
        """
        The header of the image, as a view.

        Returns:
            Optional[HeaderView]: The view of the header, or `None` when it is null.
        """
        c = _child(self._c, "header", self._i)
        return None if c is None else HeaderView(c, self._i)

    @property
    def data(self) -> bytes:
        """
        The image buffer, in the format given by `format`.

        Reading it copies the bytes of the row. The last bytes read in a batch are
        kept, so reading `data` again, or `get_data()` after it, gives the same
        `bytes` object.

        Returns:
            bytes: The image buffer.

        Raises:
            SchemaError: If the field is null.
        """
        return _bytes(self._c, "data", self._i)

    @property
    def format(self) -> ImageFormat:
        """
        The format of the buffer (`png` or `raw`).

        Returns:
            ImageFormat: The format of the buffer.

        Raises:
            SchemaError: If the field is null or holds a format the SDK does not
                know.
        """
        return _read_format(self._c, self._i)

    @property
    def width(self) -> int:
        """
        The width of the image, in pixels.

        Returns:
            int: The width of the image.

        Raises:
            SchemaError: If the field is null.
        """
        return _required(self._c, "width", self._i)

    @property
    def height(self) -> int:
        """
        The height of the image, in pixels.

        Returns:
            int: The height of the image.

        Raises:
            SchemaError: If the field is null.
        """
        return _required(self._c, "height", self._i)

    @property
    def stride(self) -> int:
        """
        The number of bytes of each row of the image.

        Returns:
            int: The row stride, in bytes.

        Raises:
            SchemaError: If the field is null.
        """
        return _required(self._c, "stride", self._i)

    @property
    def encoding(self) -> str:
        """
        The pixel encoding (e.g. `bgr8`, `mono16`).

        Returns:
            str: The pixel encoding.

        Raises:
            SchemaError: If the field is null.
        """
        return _required(self._c, "encoding", self._i)

    @property
    def is_bigendian(self) -> Optional[bool]:
        """
        Whether the original pixel data is big-endian.

        Returns:
            Optional[bool]: The byte order flag, or `None` when it is null.
        """
        return self._c.is_bigendian[self._i]


@final
class CompressedImageView(_View):
    """
    Read-only view of a
    [`CompressedImage`][mosaicolabs.models.sensors.CompressedImage] row.

    The `msg.data` of a message read from a `CompressedImage` topic. The decoding
    methods are on the object that
    [`Message.get_data()`][mosaicolabs.models.core.Message.get_data] builds.
    """

    __slots__ = ("_c", "_i")
    _FIELDS = tuple(CompressedImage.model_fields)
    _BINARY = frozenset({"data"})

    def __init__(self, columns: Columns, row: int) -> None:
        """
        Internal constructor: views are built by the streamers.

        Args:
            columns (Columns): The columns of the batch that holds the row.
            row (int): The index of the row in the batch.
        """
        self._c = columns
        self._i = row

    def _binary_size(self, name: str) -> Optional[int]:
        return self._c._size(name, self._i)

    @property
    def header(self) -> Optional[HeaderView]:
        """
        The header of the image, as a view.

        Returns:
            Optional[HeaderView]: The view of the header, or `None` when it is null.
        """
        c = _child(self._c, "header", self._i)
        return None if c is None else HeaderView(c, self._i)

    @property
    def data(self) -> bytes:
        """
        The compressed image, in the format given by `format`.

        Reading it copies the bytes of the row. The last bytes read in a batch are
        kept, so reading `data` again, or `get_data()` after it, gives the same
        `bytes` object.

        Returns:
            bytes: The compressed image.

        Raises:
            SchemaError: If the field is null.
        """
        return _bytes(self._c, "data", self._i)

    @property
    def format(self) -> ImageFormat:
        """
        The compression format (e.g. `jpeg`, `png`).

        Returns:
            ImageFormat: The compression format.

        Raises:
            SchemaError: If the field is null or holds a format the SDK does not
                know.
        """
        return _read_format(self._c, self._i)
