from fractions import Fraction
from typing import Any, List, Optional, cast

import av
import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
from PIL import Image as PILImage

from mosaicolabs.ml import DataFrameExtractor, VideoDecodingTransformer
from mosaicolabs.models.sensors import CompressedImage, ImageFormat

TOPIC = "/front/camera"
DECODED = f"{TOPIC}.CompressedImage.decoded"


def _extracted(
    images: List[Optional[bytes]], format: ImageFormat, topic: str = TOPIC
) -> pd.DataFrame:
    batch = pa.RecordBatch.from_pydict(
        {
            "timestamp_ns": pa.array(range(len(images)), pa.int64()),
            "data": pa.array(images, pa.binary()),
            "format": pa.array([format.value if i else None for i in images]),
        }
    )
    return DataFrameExtractor(cast(Any, None))._frame(
        [batch], batch.schema, topic, CompressedImage.ontology_tag()
    )


def _png(color: int) -> bytes:
    image = PILImage.new("L", (4, 2), color)
    return CompressedImage.from_image(image, ImageFormat.PNG).data


def _h264(levels: List[int]) -> List[bytes]:
    encoder = cast(av.VideoCodecContext, av.CodecContext.create("libx264", "w"))
    encoder.width, encoder.height = 64, 64
    encoder.pix_fmt = "yuv420p"
    encoder.time_base = Fraction(1, 10)
    encoder.options = {"tune": "zerolatency", "g": "100"}
    packets: List[bytes] = []
    for level in levels:
        pixels = np.full((64, 64, 3), level, np.uint8)
        packets += map(bytes, encoder.encode(av.VideoFrame.from_ndarray(pixels)))
    return packets


def test_extracted_images_are_decoded():
    df = _extracted([_png(10), None, _png(30)], ImageFormat.PNG)

    out = VideoDecodingTransformer([TOPIC]).fit_transform(df)

    assert list(out.columns) == ["timestamp_ns", DECODED]
    first, missing, last = out[DECODED]
    assert first.getpixel((0, 0)) == 10
    assert missing is None
    assert last.getpixel((0, 0)) == 30


def test_only_the_requested_topics_are_decoded():
    other = _extracted([_png(1)], ImageFormat.PNG, topic="/rear/camera")
    df = pd.concat([_extracted([_png(1)], ImageFormat.PNG), other])

    out = VideoDecodingTransformer([TOPIC, "/not/in/this/chunk"]).fit_transform(df)

    assert set(out.columns) == {DECODED, *other.columns}


def test_video_is_decoded_across_chunks():
    levels = [40, 90, 140, 190]
    packets = _h264(levels)
    assert len(packets) == len(levels)
    transformer = VideoDecodingTransformer([TOPIC])

    decoded = [
        image
        for chunk in (packets[:2], packets[2:])
        for image in transformer.fit_transform(_extracted(chunk, ImageFormat.H264))[
            DECODED
        ]
    ]

    values = [np.asarray(image).mean() for image in decoded]
    assert values == pytest.approx(levels, abs=5)
