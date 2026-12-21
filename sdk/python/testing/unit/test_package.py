import os
import subprocess
import sysconfig
import tomllib
from concurrent.futures import ThreadPoolExecutor
from importlib.metadata import distribution
from pathlib import Path

import pytest

from mosaicolabs import _core
from mosaicolabs_cli.skills.content import package_files

PYPROJECT = Path(__file__).resolve().parents[2] / "pyproject.toml"
SKILL = PYPROJECT.parent / "src/mosaicolabs_cli/skills/data/mosaico"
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


def test_skill_is_packaged():
    """With `scripts/tests --wheel`, the files are read from the wheel."""
    files = package_files()
    assert "SKILL.md" in files
    assert files == {
        name: (SKILL / name).read_bytes()
        for name in ["SKILL.md", *(f"references/{p.name}" for p in SKILL.glob("*/*"))]
    }
