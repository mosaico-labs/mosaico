import logging
from collections.abc import Iterator

import pytest


@pytest.fixture(autouse=True)
def sdk_logger_propagates() -> Iterator[None]:
    logger = logging.getLogger("mosaicolabs")
    propagate, level = logger.propagate, logger.level
    logger.propagate = True
    logger.setLevel(logging.NOTSET)
    yield
    logger.propagate = propagate
    logger.setLevel(level)
