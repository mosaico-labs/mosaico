import pytest


@pytest.fixture(autouse=True)
def no_skill_check(monkeypatch):
    """Keep the skills installed by who runs the tests out of the output of the CLI."""
    monkeypatch.setenv("MOSAICO_NO_SKILL_CHECK", "1")
