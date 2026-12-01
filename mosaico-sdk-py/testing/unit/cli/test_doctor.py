import json
import os

import pytest
from typer.testing import CliRunner

from mosaicolabs_cli.commands import doctor
from mosaicolabs_cli.main import app

runner = CliRunner()


@pytest.fixture
def config_path(tmp_path, monkeypatch):
    path = tmp_path / "config.toml"
    monkeypatch.setenv("MOSAICO_CONFIG_PATH", str(path))
    for name in ("DAEMON_URL", "API_KEY", "TLS", "CERT_PATH", "PROFILE"):
        monkeypatch.delenv(f"MOSAICO_{name}", raising=False)
    # Fail at the first refused connection instead of retrying for seconds.
    monkeypatch.setattr(doctor, "_CONNECT_TIMEOUT_S", 0)
    return path


def _doctor(*args):
    result = runner.invoke(app, [*args, "doctor", "-o", "json"])
    checks = {record["check"]: record for record in json.loads(result.stdout)}
    return result, checks


def test_no_server_configured(config_path):
    result, checks = _doctor()

    assert result.exit_code == 1
    assert checks["config"]["status"] == "ok"
    assert checks["profile"]["status"] == "error"
    assert checks["server"]["status"] == "error"
    assert "Some checks failed" in result.stderr


def test_unknown_profile(config_path):
    result, checks = _doctor("--profile", "ghost")

    assert result.exit_code == 1
    assert "'ghost' does not exist" in checks["profile"]["detail"]


def test_invalid_config(config_path):
    config_path.write_text("[[")

    result, checks = _doctor()

    assert result.exit_code == 1
    assert checks["config"]["status"] == "error"
    assert checks["profile"]["status"] == "error"


@pytest.mark.skipif(os.name != "posix", reason="POSIX permissions only")
def test_unreachable_server_and_open_permissions(config_path):
    config_path.write_text(
        '[dev]\nhost = "127.0.0.1"\nport = 1\ndefault = true\napi_key = "secret-key"\n'
    )
    config_path.chmod(0o644)

    result, checks = _doctor()

    assert result.exit_code == 1
    assert checks["config"]["status"] == "warning"
    assert checks["profile"]["status"] == "ok"
    assert "The API key is set." in checks["profile"]["detail"]
    assert checks["server"]["detail"].startswith("Cannot connect to 127.0.0.1:1")
    assert "secret-key" not in result.output


def test_missing_ca_certificate(config_path, monkeypatch, tmp_path):
    monkeypatch.setenv("MOSAICO_DAEMON_URL", "localhost:6726")
    monkeypatch.setenv("MOSAICO_CERT_PATH", str(tmp_path / "missing.pem"))

    result, checks = _doctor()

    assert result.exit_code == 1
    assert checks["profile"]["status"] == "error"
    assert "missing.pem does not exist" in checks["profile"]["detail"]
