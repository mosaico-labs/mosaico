"""
Image Transport Module.

This module handles the serialization and deserialization of image data.
It provides:
1.  **Raw Image Handling (`Image`)**: Manages uncompressed pixel data with explicit
    control over memory strides, endianness, and pixel formats (encoding).
2.  **Compressed Image Handling (`CompressedImage`)**: Manages encoded data streams
    (JPEG, PNG, H.264) using a pluggable codec architecture.
"""

# TODO: This module needs a deep refactoring:
# - It could be envisioned to collapse Image and CompressedImage in a single type;
# - Using ImageFormat as enum limits the applicability to other formats; the library may not providing codecs
#   for 'all' the formats, but doing so we are limiting the user from providing custom codecs for more clever extensibility;
# - (related to previous) Envision the use of codecs, for 'to_image' conversions

import io
import sys
from enum import Enum
from typing import Any, Dict, Iterable, List, Optional, Union

# dependencies for video handling
import av
import numpy as np
from PIL import Image as PILImage
from typing_extensions import Buffer

from mosaicolabs.enum import SerializationFormat
from mosaicolabs.errors import InvalidArgumentError
from mosaicolabs.images import _is_buffer, _pixel_bytes, decode_png, encode_png
from mosaicolabs.logging_config import get_logger

from ..core import MosaicoField, MosaicoType, Serializable
from ..core.internal.helpers import _int64_arg
from ..data import HeaderMixin

# Set the hierarchical logger
logger = get_logger(__name__)


class ImageFormat(str, Enum):
    """
    Defines the supported encoding and container formats for image data.

    The enum differentiates between **Stateless** formats (independent frames)
    and **Stateful** formats (video streams with temporal dependencies).
    """

    # --- Stateless Formats ---

    RAW = "raw"
    """Uncompressed pixel data. Represents a raw buffer of pixels (e.g., RGB, BGR, or Grayscale)."""

    PNG = "png"
    """Portable Network Graphics. A lossless compression format suitable for masks, 
    overlays, and synthetic data where pixel perfection is required."""

    JPEG = "jpeg"
    """Joint Photographic Experts Group. The standard lossy compression format for 
    natural images, balancing file size and visual quality."""

    JPG = "jpg"
    """Joint Photographic Expert Group. The standard lossy compression format for 
    natural images, balancing file size and visual quality."""

    TIFF = "tiff"
    """Tagged Image File Format. Preferred for high-bit depth (16-bit) or 
    scientific data where metadata preservation is critical."""

    # --- Stateful Formats ---

    H264 = "h264"
    """Advanced Video Coding (AVC). A stateful format using inter-frame compression. 
    Requires a `StatefulDecodingSession` to maintain temporal context."""

    HEVC = "hevc"
    """High Efficiency Video Coding (H.265). A high-performance stateful format. 
    Requires a `StatefulDecodingSession` and provides superior compression to H.264."""


# Configuration mapping string encodings (transport layer) to Python types (application layer).
# Format: "encoding_name": (NumPy_Dtype, Channel_Count, PIL_Mode)
_IMG_ENCODING_MAP: dict = {
    # 8-bit Color
    "rgb8": (np.uint8, 3, "RGB"),
    "bgr8": (np.uint8, 3, "RGB"),  # Requires BGR->RGB Swap for PIL
    "rgba8": (np.uint8, 4, "RGBA"),
    "bgra8": (np.uint8, 4, "RGBA"),  # Requires BGRA->RGBA Swap for PIL
    "mono8": (np.uint8, 1, "L"),
    "8UC1": (np.uint8, 1, "L"),
    "8UC3": (np.uint8, 3, "RGB"),
    "8UC4": (np.uint8, 4, "RGBA"),
    # --- Bayer (Treat as Grayscale "L" to preserve raw mosaic pattern) ---
    "bayer_rggb8": (np.uint8, 1, "L"),
    "bayer_bggr8": (np.uint8, 1, "L"),
    "bayer_gbrg8": (np.uint8, 1, "L"),
    "bayer_grbg8": (np.uint8, 1, "L"),
    # --- 16-bit Unsigned (Depth/IR) ---
    "mono16": (np.uint16, 1, "I;16"),
    "rgb16": (np.uint16, 3, "RGB"),
    "bgr16": (np.uint16, 3, "RGB"),
    "rgba16": (np.uint16, 4, "RGBA"),
    "bgra16": (np.uint16, 4, "RGBA"),
    "16UC1": (np.uint16, 1, "I;16"),
    "16UC3": (np.uint16, 3, "RGB"),
    "16UC4": (np.uint16, 4, "RGBA"),
    # --- 16-bit Signed ---
    "16SC1": (np.int16, 1, "I"),
    # --- 32-bit Integer ---
    "32SC1": (np.int32, 1, "I"),
    # --- 32-bit Float ---
    "32FC1": (np.float32, 1, "F"),
    # --- RAW Fallback ---
    "8UC2": (np.uint8, 2, None),
    "16UC2": (np.uint16, 2, None),
    "32FC2": (np.float32, 2, None),
    "32FC3": (np.float32, 3, None),
    "32FC4": (np.float32, 4, None),
    "64FC1": (np.float64, 1, None),
}

# Channel permutation between BGR(A) and RGB(A) layouts. Only the color channels
# are swapped: alpha must stay last. The permutation is its own inverse, so the
# same index serves both BGR->RGB and RGB->BGR.
_BGR_CHANNEL_ORDER: dict = {
    "bgr8": [2, 1, 0],
    "bgr16": [2, 1, 0],
    "bgra8": [2, 1, 0, 3],
    "bgra16": [2, 1, 0, 3],
}

_DEFAULT_IMG_FORMAT = ImageFormat.PNG

_PILLOW_FORMATS: Dict[ImageFormat, str] = {
    ImageFormat.PNG: "PNG",
    ImageFormat.JPEG: "JPEG",
    ImageFormat.JPG: "JPEG",
    ImageFormat.TIFF: "TIFF",
}


def _pillow_format(format: ImageFormat) -> str:
    name = _PILLOW_FORMATS.get(format)
    if name is None:
        supported = ", ".join(f"'{f.value}'" for f in _PILLOW_FORMATS)
        raise ValueError(
            f"'{format.value}' is not one of the supported formats: {supported}"
        )
    return name


class Image(
    Serializable,
    HeaderMixin,  # Adds Header support
):
    """
    Represents raw, uncompressed image data.

    This class provides a flattened, row-major binary representation of an image.
    It is designed to handle:
    1.  **Arbitrary Data Types**: From standard uint8 RGB to float32 Depth and uint16 IR.
    2.  **Memory Layouts**: Explicit control over `stride` (stride) and endianness (`is_bigendian`).
    3.  **Transport**: Can act as a container for RAW bytes or wrap them in lossless containers (PNG).

    Attributes:
        data (bytes): The flattened image memory buffer.
        format (ImageFormat): The format used for serialization ('png' or 'raw').
        width (int): The width of the image in pixels.
        height (int): The height of the image in pixels.
        stride (int): Bytes per row. Essential for alignment.
        encoding (str): Pixel format (e.g., 'bgr8', 'mono16').
        is_bigendian (bool): True if data is Big-Endian. Defaults to system endianness if null.
        header (optional[Header]): Optional heading containing measurement metadata

    ### Querying with the **`.Q` Proxy**
    This class is fully queryable via the **`.Q` proxy**. You can filter image data based
    on image parameters within a [`QueryOntologyCatalog`][mosaicolabs.query.builders.QueryOntologyCatalog].

    Example:
        ```python
        from mosaicolabs import MosaicoClient, QueryOntologyCatalog, Image

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter for image data based on image parameters
            qresponse = client.query(
                QueryOntologyCatalog(Image.Q.width.between(1500, 2000))
                .with_expression(Image.Q.height.between(1500, 2000))
                .with_expression(Image.Q.format.eq("png")),
            )

            # Inspect the response
            if qresponse is not None:
                # Results are automatically grouped by Sequence for easier data management
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")
        ```
    """

    __serialization_format__ = SerializationFormat.Image
    __supported_image_formats__ = [ImageFormat.PNG, ImageFormat.RAW]

    # Pydantic Fields
    data: MosaicoType.binary = MosaicoField(
        description="The flattened image memory buffer."
    )
    """
    The flattened image memory buffer.

    ### Querying with the **`.Q` Proxy**
    The data is not queryable via the `data` field (bytes are not comparable).
    """

    format: ImageFormat = MosaicoField(
        description="Container format (e.g., 'raw', 'png')."
    )
    """
    The format used for serialization ('png' or 'raw').

    ### Querying with the **`.Q` Proxy**
    The format is queryable via the `format` field.

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `Image.Q.format` | `String` | `.eq()`, `.match()`, `.in_()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.between()`, `.outside()` |

    Example:
        ```python
        from mosaicolabs import MosaicoClient, QueryOntologyCatalog, Image

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter for image data based on format
            qresponse = client.query(
                QueryOntologyCatalog(Image.Q.format.eq("png"))
            )

            # Inspect the response
            if qresponse is not None:
                # Results are automatically grouped by Sequence for easier data management
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")
        ```
    """

    width: MosaicoType.int32 = MosaicoField(description="Image width in pixels.")
    """
    The width of the image in pixels.

    ### Querying with the **`.Q` Proxy**
    The width is queryable via the `width` field.

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `Image.Q.width` | `Numeric` | `.eq()`, `.gt()`, `.gte()`, `.lt()`, `.lte()`, `.between()`, `.outside()` |

    Example:
        ```python
        from mosaicolabs import MosaicoClient, QueryOntologyCatalog, Image

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter for image data based on width
            qresponse = client.query(
                QueryOntologyCatalog(Image.Q.width.between(0, 100))
            )

            # Inspect the response
            if qresponse is not None:
                # Results are automatically grouped by Sequence for easier data management
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")
        ```
    """

    height: MosaicoType.int32 = MosaicoField(description="Image height in pixels.")
    """
    The height of the image in pixels.

    ### Querying with the **`.Q` Proxy**
    The height is queryable via the `height` field.

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `Image.Q.height` | `Numeric` | `.eq()`, `.gt()`, `.gte()`, `.lt()`, `.lte()`, `.between()`, `.outside()` |

    Example:
        ```python
        from mosaicolabs import MosaicoClient, QueryOntologyCatalog, Image

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter for image data based on height
            qresponse = client.query(
                QueryOntologyCatalog(Image.Q.height.between(0, 100))
            )

            # Inspect the response
            if qresponse is not None:
                # Results are automatically grouped by Sequence for easier data management
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")
        ```
    """

    stride: MosaicoType.int32 = MosaicoField(
        description="Bytes per row. Essential for alignment."
    )
    """
    The number of bytes per row of the image.

    ### Querying with the **`.Q` Proxy**
    The stride is queryable via the `stride` field.

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `Image.Q.stride` | `Numeric` | `.eq()`, `.gt()`, `.gte()`, `.lt()`, `.lte()`, `.between()`, `.outside()` |

    Example:
        ```python
        from mosaicolabs import MosaicoClient, QueryOntologyCatalog, Image

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter for image data based on stride
            qresponse = client.query(
                QueryOntologyCatalog(Image.Q.stride.between(0, 100))
            )

            # Inspect the response
            if qresponse is not None:
                # Results are automatically grouped by Sequence for easier data management
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")
        ```
    """

    encoding: MosaicoType.string = MosaicoField(
        description="Pixel format (e.g., 'bgr8', 'mono16')."
    )
    """
    The pixel encoding (e.g., 'bgr8', 'mono16').

    ### Querying with the **`.Q` Proxy**
    The encoding is queryable via the `encoding` field.

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `Image.Q.encoding` | `String` | `.eq()`, `.match()`, `.in_()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.between()`, `.outside()` |

    Example:
        ```python
        from mosaicolabs import MosaicoClient, QueryOntologyCatalog, Image

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter for image data based on encoding
            qresponse = client.query(
                QueryOntologyCatalog(Image.Q.encoding.eq("bgr8"))
            )

            # Inspect the response
            if qresponse is not None:
                # Results are automatically grouped by Sequence for easier data management
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")
        ```
    """

    is_bigendian: Optional[MosaicoType.bool] = MosaicoField(
        default=None,
        description="True if data is Big-Endian. Defaults to system endianness if null.",
    )
    """
    Store if the original data is Big-Endian. Optional field.

    ### Querying with the **`.Q` Proxy**
    The is_bigendian is queryable via the `is_bigendian` field.

    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `Image.Q.is_bigendian` | `Boolean` | `.eq()`, `.neq()` |

    Example:
        ```python
        from mosaicolabs import MosaicoClient, QueryOntologyCatalog, Image

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter for image data based on is_bigendian
            qresponse = client.query(
                QueryOntologyCatalog(Image.Q.is_bigendian.eq(True))
            )

            # Inspect the response
            if qresponse is not None:
                # Results are automatically grouped by Sequence for easier data management
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")
        ```
    """

    @classmethod
    def from_linear_pixels(
        cls,
        data: Union[Buffer, np.ndarray, Iterable[int]],
        stride: int,
        height: int,
        width: int,
        encoding: str,
        is_bigendian: Optional[bool] = None,
        format: Optional[ImageFormat] = _DEFAULT_IMG_FORMAT,
    ) -> "Image":
        """
        Encodes linear pixel uint8 data into the storage container.

        **The "Wide Grayscale" Trick:**
        When saving complex types (like `float32` depth or `uint16` raw) into standard
        image containers like PNG, we cannot rely on standard RGB encoders as they might
        apply color corrections or bit-depth reductions.

        Instead, this method treats the data as a raw byte stream. It reshapes the
        stream into a 2D "Grayscale" image where:
        - `Image_Height` = `Original_Height`
        - `Image_Width` = `Stride` (The full row stride in bytes)

        This guarantees that every bit of the original memory (including padding) is
        preserved losslessly. The PNG is encoded by
        [`encode_png`][mosaicolabs.images.encode_png].

        Args:
            data (Union[Buffer, np.ndarray, Iterable[int]]): The raw image bytes
                (uint8), `height * stride` of them: `bytes`, any other buffer (copied
                first, in C order) or a flattened list of bytes.
            stride (int): Row stride in bytes.
            height (int): Image height.
            width (int): Image width.
            encoding (str): Pixel format string.
            is_bigendian (Optional[bool]): True if the source data is Big-Endian.
                Defaults to system endianness if None.
            format (ImageFormat): Target container ('raw' or 'png'). An empty image
                (no bytes, `height` or `stride` 0) is always stored as 'raw'. If the
                PNG cannot be encoded, for example when the size of `data` is not
                `height * stride` or is above the limit of
                [`encode_png`][mosaicolabs.images.encode_png], a warning is logged and
                the image is stored as 'raw', with `data` unchanged.

        Returns:
            Image: An instantiated object.

        Raises:
            InvalidArgumentError: If `format` is not 'raw' or 'png', or if `height`
                or `stride` is not an int64.
        """
        if not format:
            format = _DEFAULT_IMG_FORMAT

        if format not in cls.__supported_image_formats__:
            raise InvalidArgumentError(
                f"Invalid image format '{format}'. Supported formats {cls.__supported_image_formats__}"
            )

        height = _int64_arg("height", height)
        stride = _int64_arg("stride", stride)
        raw_bytes = _pixel_bytes(data) if _is_buffer(data) else bytes(data)

        if format == ImageFormat.PNG and not raw_bytes and height * stride == 0:
            format = ImageFormat.RAW

        if format == ImageFormat.RAW:
            img_bytes = raw_bytes
        else:
            try:
                img_bytes = encode_png(raw_bytes, height, stride)
            except InvalidArgumentError as e:
                logger.warning(f"Encoding failed ('{e}'). Falling back to RAW.")
                img_bytes = raw_bytes
                format = ImageFormat.RAW

        return cls(
            data=img_bytes,
            format=format,
            width=width,
            height=height,
            stride=stride,
            is_bigendian=is_bigendian,
            encoding=encoding,
        )

    def to_linear_pixels(self) -> List[int]:
        """
        Decodes the storage container back to a linear byte list.

        Reverses the "Wide Grayscale" encoding to return the original,
        flattened memory buffer.

        Returns:
            List[int]: A list of uint8 integers representing the raw memory.

        Raises:
            InvalidArgumentError: If the data is not a valid PNG, or if the image
                is above Pillow's size limit of 178,956,970 pixels (see
                [`decode_png`][mosaicolabs.images.decode_png]).
        """
        if self.format == ImageFormat.RAW:
            return list(self.data)
        return list(decode_png(self.data))

    def to_pillow(self) -> PILImage.Image:
        """
        Converts the raw binary data into a standard PIL Image.

        This method performs the heavy lifting of interpretation:
        1.  **Decoding**: Unpacks the transport container (e.g., PNG -> bytes).
        2.  **Casting**: Interprets bytes according to `self.encoding` (e.g., as float32).
        3.  **Endianness**: Swaps bytes if the source endianness differs from the local CPU.
        4.  **Color Swap**: Converts BGR (common in OpenCV/Robotics) to RGB (required by PIL).

        Returns:
            PILImage.Image: A visualizable image object.

        Raises:
            NotImplementedError: If the encoding is unknown.
            ValueError: If data size doesn't match dimensions.
        """
        if self.encoding not in _IMG_ENCODING_MAP:
            raise NotImplementedError(
                f"Encoding '{self.encoding}' not supported for PIL conversion."
            )

        dtype, channels, mode = _IMG_ENCODING_MAP[self.encoding]
        decoded_uint8_list = self.to_linear_pixels()
        raw_bytes = bytes(decoded_uint8_list)

        # Attempt to interpret raw_bytes with the given dtype. If any error
        # (like the data cannot be evenly divided into the required number of elements)
        # convert to uint8 and then interpret (view) as dtype
        try:
            arr = np.frombuffer(raw_bytes, dtype=dtype)
        except ValueError:
            # here we only need memory contiguity
            arr = np.frombuffer(raw_bytes, dtype=np.uint8).view(dtype)

        # Handle Endianness
        system_is_little = sys.byteorder == "little"
        source_is_big = (
            self.is_bigendian
            if self.is_bigendian is not None
            else (not system_is_little)
        )

        if (source_is_big and system_is_little) or (
            not source_is_big and not system_is_little
        ):
            arr = arr.byteswap()

        # Reshape and Validate
        expected_items = self.width * self.height * channels
        if arr.size != expected_items:
            # Handle strided padding by truncation
            if arr.size > expected_items:
                arr = arr[:expected_items]
            else:
                raise ValueError(
                    f"Data size mismatch. Expected {expected_items}, got {arr.size}"
                )

        shape = (
            (self.height, self.width, channels)
            if channels > 1
            else (self.height, self.width)
        )
        arr = arr.reshape(shape)

        # Handle BGR(A) -> RGB(A)
        if self.encoding in _BGR_CHANNEL_ORDER:
            arr = arr[..., _BGR_CHANNEL_ORDER[self.encoding]]

        # Pillow has no 16-bit multi-channel modes: keep the most significant byte
        if channels > 1 and arr.dtype == np.uint16:
            arr = (arr // 256).astype(np.uint8)

        # Pillow infers the mode; an explicit one that changes the dtype raises
        return PILImage.fromarray(arr)

    @classmethod
    def from_pillow(
        cls,
        pil_image: PILImage.Image,
        target_encoding: Optional[str] = None,
        output_format: Optional[ImageFormat] = None,
    ) -> "Image":
        """
        Factory method to create an Image from a PIL object.

        Automatically handles:

        - Data flattening (row-major).
        - Stride calculation.
        - RGB to BGR conversion (if target_encoding requires it).
        - Type casting (e.g., float -> uint8).

        Args:
            pil_image (PILImage.Image): Source image.
            target_encoding (Optional[str]): Target pixel format (e.g., "bgr8"). If
                None, it follows the mode of the image. An image whose mode has no
                matching encoding (e.g., a palette or CMYK image) is converted to
                "rgba8" if it has transparency, or to "rgb8" otherwise.
            output_format (Optional[ImageFormat]): Target container ('raw' or
                'png'). Defaults to 'png' if None. An image that cannot be stored
                as 'png' is stored as 'raw', as in
                [`from_linear_pixels`][mosaicolabs.models.sensors.Image.from_linear_pixels].

        Returns:
            Image: Populated data object.

        Raises:
            InvalidArgumentError: If `output_format` is not 'raw' or 'png'.
        """

        # Default encoding inference
        if target_encoding is None:
            mode_map = {
                "L": "mono8",
                "RGB": "rgb8",
                "RGBA": "rgba8",
                "F": "32FC1",
                "I": "32SC1",
                "I;16": "mono16",
                "I;16B": "mono16",
            }
            if pil_image.mode == "1":
                pil_image = pil_image.convert("L")
            elif pil_image.mode not in mode_map:
                pil_image = pil_image.convert(
                    "RGBA" if pil_image.has_transparency_data else "RGB"
                )
            target_encoding = mode_map[pil_image.mode]

        arr = np.array(pil_image)

        expected_dtype, _, _ = _IMG_ENCODING_MAP.get(
            target_encoding, (np.uint8, 1, None)
        )

        # Enforce Type
        if arr.dtype != expected_dtype:
            # Expand 8-bit color to the full 16-bit range: x257 (= 65535 / 255)
            # replicates the byte (0xAB -> 0xABAB), so 255 -> 65535 and the
            # `// 256` in `to_pillow` recovers the original value exactly
            if arr.ndim == 3 and arr.dtype == np.uint8 and expected_dtype == np.uint16:
                arr = arr.astype(np.uint16) * 257
            else:
                arr = arr.astype(expected_dtype)

        # Handle RGB(A) -> BGR(A)
        if target_encoding in _BGR_CHANNEL_ORDER:
            if arr.ndim == 3:
                arr = arr[..., _BGR_CHANNEL_ORDER[target_encoding]]

        # Ensure contiguous memory for correct stride calc
        arr = np.ascontiguousarray(arr)

        raw_bytes = arr.tobytes()
        stride = arr.itemsize * int(np.prod(arr.shape[1:]))
        height, width = arr.shape[:2]

        return cls.from_linear_pixels(
            data=raw_bytes,
            stride=stride,
            width=width,
            format=output_format,
            encoding=target_encoding,
            height=height,
            is_bigendian=sys.byteorder == "big",
        )


class StatefulDecodingSession:
    """
    Manages the stateful decoding of video streams for a specific reading session.

    Unlike standard image formats (JPEG/PNG), video encodings like H.264 and HEVC
    utilize temporal compression (P-frames and B-frames), which require a persistent
    decoding state (reference frames).

    This class maintains unique `av.CodecContext` instances for each provided
    context string (typically the `topic_name`), ensuring that interleaved frames
    from multiple video topics do not interfere with each other.

    Supported Formats:
        - `ImageFormat.H264`
        - `ImageFormat.HEVC`

    Example:
        ```python
        from mosaicolabs import CompressedImage, ImageFormat, MosaicoClient
        from mosaicolabs.models.sensors import StatefulDecodingSession

        with MosaicoClient.connect("localhost", 6726) as client:
            seq_handler = client.sequence_handler("multi_camera_mission")

            # Initialize the session contextually with the data streamer
            decoding_session = StatefulDecodingSession()

            # Iterate through interleaved topics
            for topic, msg in seq_handler.get_data_streamer():
                img = msg.get_data()

                if not isinstance(img, CompressedImage):
                    # It is not a CompressedImage
                    continue

                if img.format in [ImageFormat.H264, ImageFormat.HEVC]:
                    # Use the session for stateful video decoding
                    # The 'context' parameter ensures we use the correct reference frames for this topic
                    pil_img = decoding_session.decode(
                        img_bytes=img.data,
                        format=img.format,
                        context=topic.name
                    )
                else:
                    # Use standard stateless decoding for JPEG/PNG
                    pil_img = img.to_image()

                if pil_img:
                    pil_img.show()

            decoding_session.close()
        ```
    """

    __suppported_formats__ = [ImageFormat.H264, ImageFormat.HEVC]

    def __init__(self):
        # Key: topic_name (str) -> Value: av.CodecContext
        self._decoders: Dict[str, av.CodecContext] = {}

    def decode(
        self,
        *,
        img_bytes: bytes,
        format: ImageFormat,
        context: str,
    ) -> Optional[PILImage.Image]:
        """
        Decodes stateful compressed image data (video frames) using a persistent
        temporal context.

        It utilizes the `context` string to look up or initialize a persistent
        `av.CodecContext`. This ensures that P-frames and B-frames are correctly
        applied to the reference frames of their specific stream.

        Args:
            img_bytes (bytes): The raw compressed binary blob extracted from a
                `CompressedImage` message.
            format (ImageFormat): The encoding format. Expected to be a stateful
                format supported by the session (e.g., `ImageFormat.H264` or
                `ImageFormat.HEVC`).
            context (str): A unique identifier for the data stream, typically the
                `topic_name`. This key isolates the decoding state to prevent
                memory corruption when frames from multiple sources are
                interleaved in the same processing loop.

        Returns:
            Optional[PILImage.Image]:
                - A `PIL.Image.Image` object containing the decoded frame.
                - `None` if the format is unsupported, the data is corrupted,
                  or the frame is a non-visual packet (e.g., internal metadata).

        Note:
            The first few calls to this method for a new `context` may return
            `None` if the stream starts with inter-frames (P/B) before hitting
            an IDR-frame (I-frame/Keyframe).

        """
        if format not in self.__suppported_formats__:
            type_error = [f"'{fmt.value}'" for fmt in self.__suppported_formats__]
            logger.error(
                f"Input format '{format.value}' not among the supported formats: {type_error}"
            )
            return None

        return self._decode_video_frame(img_bytes, format, context)

    def _decode_video_frame(
        self,
        img_data: bytes,
        format: ImageFormat,
        context: str,
    ) -> Optional[PILImage.Image]:
        # Lazy initialization of the decoder for this specific topic
        if context not in self._decoders:
            try:
                self._decoders[context] = av.CodecContext.create(format, "r")
                logger.debug(f"Created new decoder context for context: '{context}'")
            except Exception as e:
                logger.error(f"Failed to create decoder for context '{context}': '{e}'")
                return None

        decoder = self._decoders[context]

        try:
            packet = av.Packet(img_data)
            frames: List[av.VideoFrame] = decoder.decode(packet)

            # Return the first available frame
            if frames:
                return frames[0].to_image()  # PyAV >= 0.5.0 supports .to_image() (PIL)

        except Exception as e:
            logger.warning(f"Decoding error on '{context}': '{e}'")
            # Optional: Implement reset logic here if the stream is truly corrupted

        return None

    def close(self):
        """Explicitly release resources (optional, GC usually handles this)."""
        self._decoders.clear()


class _StatelessDefaultCodec:
    """
    Standard codec implementation using the Pillow (PIL) library.

    `decode` ignores the format. `encode` accepts only the formats that Pillow can
    save: 'png', 'jpeg', 'jpg' and 'tiff'. Both log the error and return None when
    they fail.
    """

    def decode(
        self, *, img_bytes: bytes, format: ImageFormat
    ) -> Optional[PILImage.Image]:
        """Decodes bytes using PIL.Image.open."""
        try:
            image = PILImage.open(io.BytesIO(img_bytes))
            image.load()
            return image
        except Exception as e:
            logger.error(f"_DefaultCodec decode error: '{e}'")
            return None

    def encode(
        self, image: PILImage.Image, format: ImageFormat, **kwargs
    ) -> Optional[bytes]:
        """Encodes image using PIL.Image.save."""
        buf = io.BytesIO()
        try:
            image.save(buf, format=_pillow_format(format), **kwargs)
            return buf.getvalue()
        except Exception as e:
            logger.error(f"_DefaultCodec encode error: '{e}'")
            return None


# --- Data Structure ---


class CompressedImage(
    Serializable,
    HeaderMixin,  # Adds Header support
):
    """
    Represents image data stored as a compressed binary blob (e.g. JPEG, PNG, H264, ...).

    This class acts as a data container for encoded streams. It distinguishes
    between:
    1.  **Stateless Formats (JPEG, PNG, TIFF)**: Can be decoded directly via
        `.to_image()`.
    2.  **Stateful Formats (H.264, HEVC)**: Require a `StatefulDecodingSession`
        to maintain reference frames across multiple messages.

    Attributes:
        data (bytes): The compressed binary payload.
        format (str): The format identifier string (e.g., 'jpeg', 'png').
        header (optional[Header]): Optional heading containing measurement metadata

    ### Querying with the **`.Q` Proxy**
    This class is fully queryable via the **`.Q` proxy**. You can filter image data based
    on image parameters within a [`QueryOntologyCatalog`][mosaicolabs.query.builders.QueryOntologyCatalog].

    Example "Reading H264 `CompressedImage`":
        ```python
        from mosaicolabs import CompressedImage, ImageFormat, MosaicoClient
        from mosaicolabs.models.sensors import StatefulDecodingSession

        with MosaicoClient.connect("localhost", 6726) as client:
            seq_handler = client.sequence_handler("multi_camera_mission")

            # Initialize the session contextually with the data streamer
            decoding_session = StatefulDecodingSession()

            # Iterate through interleaved topics
            for topic, msg in seq_handler.get_data_streamer():
                img = msg.get_data()

                if not isinstance(img, CompressedImage):
                    # It is not a CompressedImage
                    continue

                if img.format in [ImageFormat.H264, ImageFormat.HEVC]:
                    # Use the session for stateful video decoding
                    # The 'context' parameter ensures we use the correct reference frames for this topic
                    pil_img = decoding_session.decode(
                        img_bytes=img.data,
                        format=img.format,
                        context=topic.name
                    )
                else:
                    # Use standard stateless decoding for JPEG/PNG
                    pil_img = img.to_image()

                if pil_img:
                    pil_img.show()

            decoding_session.close()
        ```
    """

    __serialization_format__ = SerializationFormat.Image

    data: MosaicoType.binary = MosaicoField(
        description="The serialized (compressed) image data as bytes."
    )
    """
    The serialized (compressed) image data as bytes.

    ### Querying with the **`.Q` Proxy**
    The data is not queryable via the `data` field (bytes are not comparable).
    """

    format: ImageFormat = MosaicoField(
        description="The compression format (e.g., 'jpeg', 'png')."
    )
    """
    The compression format (e.g., 'jpeg', 'png').

    ### Querying with the **`.Q` Proxy**
    | Field Access Path | Queryable Type | Supported Operators |
    | :--- | :--- | :--- |
    | `CompressedImage.Q.format` | `String` | `.eq()`, `.match()`, `.in_()`, `.lt()`, `.gt()`, `.leq()`, `.geq()`, `.between()`, `.outside()` |

    Example:
        ```python
        from mosaicolabs import MosaicoClient, CompressedImage, QueryOntologyCatalog

        with MosaicoClient.connect("localhost", 6726) as client:
            # Filter for image data based on image parameters
            qresponse = client.query(
                QueryOntologyCatalog(CompressedImage.Q.format.eq("jpeg"))
            )

            # Inspect the response
            if qresponse is not None:
                # Results are automatically grouped by Sequence for easier data management
                for item in qresponse:
                    print(f"Sequence: {item.sequence.name}")
                    print(f"Topics: {[topic.name for topic in item.topics]}")
        ```
    """

    def to_image(
        self,
        codec: Optional[Any] = None,
        **kwargs: Any,
    ) -> Optional[PILImage.Image]:
        """
        Decompresses the stored binary data into a usable PIL Image object.

        This method serves as the standard interface for converting compressed binary
        blobs back into pixel data. It defaults to a stateless decoding approach
        suitable for independent image frames.

        Args:
            codec (Optional[Any]): An optional codec instance implementing the
                `.decode(img_bytes, format, **kwargs)` interface. If `None`,
                it defaults to `_StatelessDefaultCodec`. This allows for the
                injection of custom, optimized, or hardware-accelerated decoders.
            **kwargs: Arbitrary keyword arguments passed directly to the codec's
                decode method (e.g., quality hints or specific decoder flags).

        Warning:
            **Stateless Default**: The default codec cannot maintain temporal
            state. For stateful formats like **H.264** or **HEVC**, calling this
            method without a specialized `codec` will return `None`.

            For multi-topic video sequences, use `StatefulDecodingSession.decode()`
            instead to prevent memory corruption and visual artifacts caused by
            interleaved P-frames.

        Returns:
            Optional[PILImage.Image]: A ready-to-use Pillow image object.
                Returns `None` if the data is empty, the format is stateful
                (and no compatible codec was provided), or decoding fails.

        Example "Reading PNG `CompressedImage`":
            ```python
            from mosaicolabs import MosaicoClient, CompressedImage

            with MosaicoClient.connect("localhost", 6726) as client:
                seq_handler = client.sequence_handler("multi_camera_mission")

                # Iterate through interleaved topics
                for topic, msg in seq_handler.get_data_streamer():
                    img = msg.get_data()

                    if not isinstance(img, CompressedImage):
                        # It is not a CompressedImage
                        continue

                    # Standard usage for JPEG/PNG
                    pil_img = img.to_image()
            ```

        Example "Reading H264 `CompressedImage`":
            ```python
            from mosaicolabs import CompressedImage, ImageFormat, MosaicoClient
            from mosaicolabs.models.sensors import StatefulDecodingSession

            with MosaicoClient.connect("localhost", 6726) as client:
                seq_handler = client.sequence_handler("multi_camera_mission")

                # Initialize the session contextually with the data streamer
                decoding_session = StatefulDecodingSession()

                # Iterate through interleaved topics
                for topic, msg in seq_handler.get_data_streamer():
                    img = msg.get_data()

                    if not isinstance(img, CompressedImage):
                        # It is not a CompressedImage
                        continue

                    if img.format in [ImageFormat.H264, ImageFormat.HEVC]:
                        # Use the session for stateful video decoding
                        # The 'context' parameter ensures we use the correct reference frames for this topic
                        pil_img = decoding_session.decode(
                            img_bytes=img.data,
                            format=img.format,
                            context=topic.name
                        )
                    else:
                        # Use standard stateless decoding for JPEG/PNG
                        pil_img = img.to_image()

                    if pil_img:
                        pil_img.show()

                decoding_session.close()
            ```
        """
        if not self.data:
            return None

        if codec is None:
            codec = _StatelessDefaultCodec()

        return codec.decode(img_bytes=self.data, format=self.format, **kwargs)

    @classmethod
    def from_image(
        cls,
        image: PILImage.Image,
        format: ImageFormat = ImageFormat.PNG,
        # TODO: enable param when allowing generic formats (not via Enum)
        # codec: Optional[CompressedImageCodec] = None,
        **kwargs: Any,
    ) -> "CompressedImage":
        """
        Factory method to create a CompressedImage from a PIL Image.

        NOTE: The image is encoded with Pillow, so only 'png', 'jpeg', 'jpg' (the same
        encoding as 'jpeg') and 'tiff' work. Encode the stateful formats ('h264',
        'hevc') with your own encoder. 'raw' is refused because a `CompressedImage`
        does not hold the size and the encoding needed to read raw pixels: store them
        in an [`Image`][mosaicolabs.models.sensors.Image], with
        [`Image.from_pillow`][mosaicolabs.models.sensors.Image.from_pillow].

        Args:
            image (PILImage.Image): The source Pillow image.
            format (ImageFormat): The target compression format (default: 'png').
            **kwargs: Additional arguments passed to Pillow's `Image.save`
                      (e.g., quality=90).

        Returns:
            CompressedImage: A new instance containing the compressed bytes.

        Raises:
            RuntimeError: If the image cannot be encoded in `format`: always for
                'raw', 'h264' and 'hevc', and for an image mode that the format does
                not support (for example RGBA as 'jpeg'). The original error is
                chained as the cause.
        """
        fmt_lower = format.value.lower()
        buf = io.BytesIO()
        try:
            image.save(buf, format=_pillow_format(format), **kwargs)
        except Exception as e:
            raise RuntimeError(
                f"Failed to create CompressedImage (format: '{fmt_lower}'): {e}"
            ) from e
        return cls(data=buf.getvalue(), format=format)
