import pytest

from . import fakes


@pytest.fixture(autouse=True)
def _close_created():
    yield
    created, fakes.CREATED[:] = list(fakes.CREATED), []
    for item in created:
        close = getattr(item, "_release_player", None) or getattr(item, "close", None)
        if close is not None:
            close()
