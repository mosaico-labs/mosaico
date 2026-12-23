import pytest
from typer.testing import CliRunner

from mosaicolabs_cli import main as main_module
from mosaicolabs_cli.main import app

runner = CliRunner()


class TestAppEntrypoint:
    def test_no_args_shows_help(self):
        result = runner.invoke(app, [])
        assert result.exit_code == 0 or result.exit_code == 2
        assert "USAGE" in result.output

    def test_help_flag(self):
        result = runner.invoke(app, ["--help"], prog_name="mosaico")
        assert result.exit_code == 0
        assert "USAGE\n  mosaico <command> [flags]" in result.output
        assert "╭" not in result.output
        assert "profile" in result.output
        assert "sequence" in result.output
        assert "topic" in result.output
        assert "extension" in result.output

    def test_command_help_lists_flags_and_fields(self):
        result = runner.invoke(app, ["profile", "ls", "--help"], prog_name="mosaico")
        assert result.exit_code == 0
        assert "-o, --output string" in result.output
        assert "INHERITED FLAGS\n      --profile string" in result.output
        assert "FIELDS\n  name " in result.output
        assert result.output.isascii()

    def test_unknown_command(self, monkeypatch, tmp_path):
        monkeypatch.setenv("MOSAICO_CONFIG_PATH", str(tmp_path / "c.toml"))
        monkeypatch.setenv("PATH", str(tmp_path))
        result = runner.invoke(app, ["nonexistent-command-xyz"])
        assert result.exit_code != 0

    @pytest.mark.parametrize("args", [[], ["--help"]])
    def test_help_points_ai_agents_to_the_skill(self, args):
        result = runner.invoke(app, args, prog_name="mosaico")
        commands = result.output.partition("COMMANDS\n")[2]
        assert " ".join(commands.split()).startswith(
            "skills: Instructions for AI agents on how to use this CLI. "
            "Read this before starting."
        )
        assert result.output.count("AI agent? Run: mosaico skills") == 1

    @pytest.mark.parametrize(
        "args",
        [
            ["nonexistent-command-xyz"],
            ["--nonexistent-option"],
            ["profile", "default"],
            ["inject", "mcap", "missing.mcap"],
        ],
    )
    def test_usage_errors_end_with_the_hint_for_ai_agents(
        self, args, monkeypatch, tmp_path
    ):
        monkeypatch.setenv("MOSAICO_CONFIG_PATH", str(tmp_path / "c.toml"))
        monkeypatch.setenv("PATH", str(tmp_path))
        result = runner.invoke(app, args)
        assert result.exit_code == 2
        assert result.stdout == ""
        assert result.stderr.splitlines()[-1] == "AI agent? Run: mosaico skills"


class TestMainCallback:
    def test_profile_flag_propagates(self, monkeypatch, tmp_path):
        config_path = tmp_path / "config.toml"
        config_path.write_text(
            '[testprofile]\nhost = "callback.test"\nport = "6276"\ndefault = false\n'
        )
        monkeypatch.setenv("MOSAICO_CONFIG_PATH", str(config_path))
        monkeypatch.delenv("MOSAICO_DAEMON_URL", raising=False)
        monkeypatch.delenv("MOSAICO_API_KEY", raising=False)
        monkeypatch.delenv("MOSAICO_TLS", raising=False)
        monkeypatch.delenv("MOSAICO_CERT_PATH", raising=False)

        result = runner.invoke(app, ["--profile", "testprofile", "profile", "ls"])
        assert result.exit_code == 0

    def test_profile_subcommand_does_not_require_connection(
        self, monkeypatch, tmp_path
    ):
        monkeypatch.setenv("MOSAICO_CONFIG_PATH", str(tmp_path / "empty.toml"))
        monkeypatch.delenv("MOSAICO_DAEMON_URL", raising=False)
        monkeypatch.delenv("MOSAICO_API_KEY", raising=False)
        monkeypatch.delenv("MOSAICO_TLS", raising=False)
        monkeypatch.delenv("MOSAICO_CERT_PATH", raising=False)

        result = runner.invoke(app, ["profile", "ls"])
        assert result.exit_code == 0


class TestSubcommandHelp:
    @pytest.mark.parametrize(
        "subcommand",
        ["profile", "sequence", "topic", "extension"],
    )
    def test_subcommand_help(self, subcommand):
        result = runner.invoke(app, [subcommand, "--help"])
        assert result.exit_code == 0
        assert "ls" in result.output or "Usage" in result.output


def _fail_to_connect():
    try:
        raise ConnectionRefusedError("Connection refused")
    except OSError as e:
        raise ConnectionError("Cannot reach the server.\nRetried 3 times.") from e


class TestEntryPoint:
    def test_unexpected_error_is_one_line(self, monkeypatch, capsys):
        monkeypatch.setattr(main_module, "app", _fail_to_connect)
        monkeypatch.delenv("MOSAICO_DEBUG", raising=False)

        with pytest.raises(SystemExit) as exit_info:
            main_module.main()

        assert exit_info.value.code == 1
        assert capsys.readouterr().err == (
            "Cannot reach the server: Connection refused\n"
        )

    def test_debug_shows_the_traceback(self, monkeypatch):
        monkeypatch.setattr(main_module, "app", _fail_to_connect)
        monkeypatch.setenv("MOSAICO_DEBUG", "1")

        with pytest.raises(ConnectionError):
            main_module.main()
