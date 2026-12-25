import inspect

import pandas as pd
import pytest

from mosaicolabs.ml import SyncAsOf, SyncTransformer, VideoDecodingTransformer

TRANSFORMERS = [
    SyncTransformer(5, policy=SyncAsOf(10), timestamp_column="t"),
    VideoDecodingTransformer(["/camera"]),
]


@pytest.mark.parametrize("transformer", TRANSFORMERS, ids=lambda t: type(t).__name__)
def test_every_parameter_is_an_attribute(transformer):
    for name in inspect.signature(type(transformer)).parameters:
        assert hasattr(transformer, name)


@pytest.mark.parametrize("transformer", TRANSFORMERS, ids=lambda t: type(t).__name__)
def test_clone_keeps_the_parameters(transformer):
    base = pytest.importorskip("sklearn.base")

    cloned = base.clone(transformer)

    assert cloned is not transformer
    assert cloned.get_params().keys() == transformer.get_params().keys()
    assert repr(cloned)


def test_changed_rate_is_used():
    transformer = SyncTransformer(1)
    transformer.target_fps = 2
    df = pd.DataFrame({"timestamp_ns": [0, 1_000_000_000], "value": [1.0, 2.0]})

    out = transformer.fit(df).transform(df)

    assert out["timestamp_ns"].tolist() == [0, 500_000_000, 1_000_000_000]
