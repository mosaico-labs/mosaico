import os
import subprocess
import sysconfig
import tomllib
from concurrent.futures import ThreadPoolExecutor
from importlib.metadata import distribution
from pathlib import Path

import pytest

from mosaicolabs import _core

PYPROJECT = Path(__file__).resolve().parents[2] / "pyproject.toml"
SCRIPTS = {
    ep.name: ep.value
    for ep in distribution("mosaicolabs").entry_points
    if ep.group == "console_scripts"
}


@pytest.fixture(scope="module")
def helps():
    bin_dir = Path(sysconfig.get_path("scripts"))
    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}

    def run(name):
        return subprocess.run(
            [bin_dir / name, "--help"],
            capture_output=True,
            text=True,
            timeout=120,
            env=env,
        )

    with ThreadPoolExecutor() as pool:
        return dict(zip(SCRIPTS, pool.map(run, SCRIPTS)))


def test_scripts_declared():
    with PYPROJECT.open("rb") as f:
        assert SCRIPTS == tomllib.load(f)["project"]["scripts"]


@pytest.mark.parametrize("name", sorted(SCRIPTS))
def test_script_help(helps, name):
    done = helps[name]
    assert done.returncode == 0, done.stderr


def test_core_for_python():
    suffix = sysconfig.get_config_var("EXT_SUFFIX")
    assert Path(_core.__file__).name == f"_core{suffix}"
