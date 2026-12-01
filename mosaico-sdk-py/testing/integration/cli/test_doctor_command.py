import json

from typer.testing import CliRunner

from mosaicolabs_cli.main import app


def test_doctor_reports_the_server_version(
    cli_runner: CliRunner, cli_env: dict, tmp_path
):
    env = {**cli_env, "MOSAICO_CONFIG_PATH": str(tmp_path / "config.toml")}

    result = cli_runner.invoke(app, ["doctor", "-o", "json"], env=env)

    assert result.exit_code == 0, result.output
    checks = {record["check"]: record for record in json.loads(result.stdout)}
    assert [record["status"] for record in checks.values()] == ["ok", "ok", "ok"]
    assert checks["server"]["detail"].startswith("The server runs mosaicod ")
