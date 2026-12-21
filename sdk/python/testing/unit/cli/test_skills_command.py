import pytest
from typer.testing import CliRunner

from mosaicolabs_cli.main import app
from mosaicolabs_cli.skills.content import package_files

runner = CliRunner()


@pytest.mark.parametrize("file", package_files())
def test_prints_the_file_and_nothing_else(file):
    guide = file.removeprefix("references/").removesuffix(".md")
    args = ["skills"] if file == "SKILL.md" else ["skills", guide]
    result = runner.invoke(app, args)
    assert result.exit_code == 0
    assert result.stdout.encode() == package_files()[file]
    assert result.stderr == ""


def test_works_with_invalid_profiles(monkeypatch, tmp_path):
    config = tmp_path / "config.toml"
    config.write_text("not toml")
    monkeypatch.setenv("MOSAICO_CONFIG_PATH", str(config))
    assert runner.invoke(app, ["skills"]).exit_code == 0
