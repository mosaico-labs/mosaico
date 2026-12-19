import pytest

from mosaicolabs.bridges.base_injector import _check_upload_status
from mosaicolabs.enum import SessionStatus


def test_discarded_raises() -> None:
    with pytest.raises(RuntimeError, match="No topic was uploaded to sequence 'seq'"):
        _check_upload_status(SessionStatus.Discarded, "seq")


def test_finalized_passes() -> None:
    _check_upload_status(SessionStatus.Finalized, "seq")
