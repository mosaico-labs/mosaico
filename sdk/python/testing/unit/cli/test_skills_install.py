import io
import json
import sys
from pathlib import Path

import pytest
from typer.testing import CliRunner

from mosaicolabs_cli.main import app
from mosaicolabs_cli.skills import installer
from mosaicolabs_cli.skills.agents import Agent, Scope, skill_folder
from mosaicolabs_cli.skills.content import package_files, read_files
from mosaicolabs_cli.skills.installer import MANIFEST_FILE, cli_version, install_skill

runner = CliRunner()


@pytest.fixture(autouse=True)
def home(monkeypatch, tmp_path) -> Path:
    """A temporary home folder, with the current folder in a temporary project."""
    (tmp_path / "home").mkdir()
    (tmp_path / "project/.git").mkdir(parents=True)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("USERPROFILE", str(tmp_path / "home"))
    monkeypatch.setenv("MOSAICO_CONFIG_PATH", str(tmp_path / "config.toml"))
    monkeypatch.delenv("MOSAICO_NO_SKILL_CHECK")
    monkeypatch.chdir(tmp_path / "project")
    return tmp_path / "home"


@pytest.fixture
def skill(home) -> Path:
    return home / ".claude/skills/mosaico"


@pytest.fixture(params=["outdated", "modified"])
def previous(request, monkeypatch, skill) -> str:
    """Install a skill that is not the one of the package."""
    install_old_version(monkeypatch, skill)
    if request.param == "modified":
        (skill / "SKILL.md").write_text("mine")
    return request.param


def install_old_version(monkeypatch, folder: Path) -> None:
    with monkeypatch.context() as patch:
        patch.setattr(installer, "cli_version", lambda: "0.0.1")
        patch.setattr(installer, "package_files", lambda: {"SKILL.md": b"old"})
        install_skill(folder)


def assert_installed(folder: Path) -> None:
    contents = read_files(folder)
    assert json.loads(contents.pop(MANIFEST_FILE))["version"] == cli_version()
    assert contents == package_files()


class TestFolders:
    @pytest.mark.parametrize("scope", ["user", "project"])
    @pytest.mark.parametrize(
        ("agent", "folder"),
        [
            ("claude", ".claude"),
            ("codex", ".agents"),
            ("copilot", ".agents"),
            ("cursor", ".agents"),
            ("gemini", ".agents"),
        ],
    )
    def test_agent_and_scope(self, home, agent, folder, scope):
        args = ["skills", "install", "--agent", agent, "--scope", scope]
        assert runner.invoke(app, args).exit_code == 0
        base = home if scope == "user" else Path.cwd()
        assert_installed(base / folder / "skills/mosaico")

    def test_all_writes_each_folder_once(self, home):
        result = runner.invoke(app, ["skills", "install", "--agent", "all"])
        assert result.stderr.count("Installed the Mosaico skill") == 2
        assert {path.name for path in home.iterdir()} == {".claude", ".agents"}

    def test_project_is_the_root_of_the_repository(self, monkeypatch):
        root = Path.cwd()
        (root / "src").mkdir()
        monkeypatch.chdir(root / "src")
        folder = skill_folder(Agent.CLAUDE, Scope.PROJECT)
        assert folder == root / ".claude/skills/mosaico"


class TestReplace:
    def test_current_skill_is_left_alone(self, skill):
        install_skill(skill)
        (skill / "references/.DS_Store").touch()  # Written by the macOS Finder
        before = skill.stat().st_ino
        result = runner.invoke(app, ["skills", "install"])
        assert result.exit_code == 0
        assert "is up to date" in result.stderr
        assert skill.stat().st_ino == before

    def test_same_files_from_another_version(self, monkeypatch, skill):
        """The version is updated without asking, or its warning would never stop."""
        with monkeypatch.context() as patch:
            patch.setattr(installer, "cli_version", lambda: "0.0.1")
            install_skill(skill)
        assert runner.invoke(app, ["skills", "install"]).exit_code == 0
        assert_installed(skill)

    @pytest.mark.parametrize("reply", ["y", "n"])
    def test_confirmation(self, monkeypatch, skill, previous, reply):
        before = read_files(skill.parent)
        terminal = io.StringIO(f"{reply}\n")
        terminal.isatty = lambda: True
        monkeypatch.setattr(sys, "stdin", terminal)
        with pytest.raises(SystemExit) as exit_info:
            app(["skills", "install"])
        assert exit_info.value.code == 0
        if reply == "y":
            assert_installed(skill)
        else:
            assert read_files(skill.parent) == before

    def test_yes_does_not_ask(self, skill, previous):
        assert runner.invoke(app, ["skills", "install", "--yes"]).exit_code == 0
        assert_installed(skill)
        backup = skill.with_name("mosaico.bak")
        assert backup.exists() == (previous == "modified")

    def test_no_terminal(self, skill, previous):
        before = read_files(skill.parent)
        result = runner.invoke(app, ["skills", "install"])
        assert result.exit_code == 2
        assert "run: mosaico skills install --yes" in result.stderr
        assert read_files(skill.parent) == before

    def test_agents_do_not_load_the_backup(self, skill):
        """Here of a skill that the CLI did not write."""
        skill.mkdir(parents=True)
        (skill / "SKILL.md").write_text("mine")
        assert runner.invoke(app, ["skills", "install", "--yes"]).exit_code == 0
        backup = skill.with_name("mosaico.bak")
        assert read_files(backup) == {"SKILL.md.bak": b"mine"}

    def test_a_backup_is_never_replaced(self, skill):
        for text in ("first", "second"):
            install_skill(skill)
            (skill / "SKILL.md").write_text(text)
            result = runner.invoke(app, ["skills", "install", "--yes"])
        assert result.exit_code == 1
        assert "already exists" in result.stderr
        assert (skill / "SKILL.md").read_text() == "second"
        backup = skill.with_name("mosaico.bak")
        assert (backup / "SKILL.md.bak").read_text() == "first"

    @pytest.mark.parametrize("step", ["copy", "swap"])
    def test_a_failure_keeps_the_previous_skill(
        self, monkeypatch, skill, previous, step
    ):
        before = read_files(skill.parent)
        rename, write_bytes = Path.rename, Path.write_bytes

        def fail_on_copy(path, data):
            if step == "copy" and path.parent.name == "references":
                raise OSError("No space left on device")
            return write_bytes(path, data)

        def fail_on_swap(path, target):
            if step == "swap" and path.name == "new":
                raise OSError("No space left on device")
            return rename(path, target)

        monkeypatch.setattr(Path, "write_bytes", fail_on_copy)
        monkeypatch.setattr(Path, "rename", fail_on_swap)
        result = runner.invoke(app, ["skills", "install", "--yes"])
        assert result.exit_code == 1
        assert "No space left on device" in result.stderr
        assert read_files(skill.parent) == before


class TestStaleWarning:
    @pytest.mark.parametrize(
        ("folder", "options"),
        [
            ("home/.claude", ""),
            ("home/.agents", " --agent codex"),
            ("project/.claude", " --scope project"),
        ],
    )
    def test_its_command_stops_it(self, monkeypatch, tmp_path, folder, options):
        install_old_version(monkeypatch, tmp_path / folder / "skills/mosaico")
        result = runner.invoke(app, ["profile", "ls", "-o", "json"])
        assert json.loads(result.stdout) == []
        command = f"skills install{options}"
        assert result.stderr.splitlines()[0] == (
            "The installed Mosaico skill is version 0.0.1, the CLI is version "
            f"{cli_version()}. Run: mosaico {command}"
        )
        update = runner.invoke(app, [*command.split(), "--yes"])
        assert "The installed Mosaico skill" not in update.stderr
        assert "skill" not in runner.invoke(app, ["profile", "ls"]).stderr

    def test_can_be_turned_off(self, monkeypatch, skill):
        install_old_version(monkeypatch, skill)
        monkeypatch.setenv("MOSAICO_NO_SKILL_CHECK", "1")
        assert "skill" not in runner.invoke(app, ["profile", "ls"]).stderr

    def test_a_failed_check_does_not_stop_the_command(self, monkeypatch, tmp_path):
        (tmp_path / "deleted").mkdir()
        monkeypatch.chdir(tmp_path / "deleted")
        (tmp_path / "deleted").rmdir()
        assert runner.invoke(app, ["profile", "ls"]).exit_code == 0
