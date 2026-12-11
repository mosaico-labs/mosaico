import pytest

from mosaicolabs.bridges.base_injector import _check_upload_status
from mosaicolabs.enum import SessionStatus


def test_check_upload_status_passes_when_finalized():
    _check_upload_status(SessionStatus.Finalized, "seq")


@pytest.mark.parametrize(
    "status, message",
    [
        (SessionStatus.Error, "Upload might have failed"),
        (SessionStatus.Discarded, "No topic was uploaded to sequence 'seq'"),
    ],
)
def test_check_upload_status_raises(status: SessionStatus, message: str):
    with pytest.raises(RuntimeError, match=message):
        _check_upload_status(status, "seq")
