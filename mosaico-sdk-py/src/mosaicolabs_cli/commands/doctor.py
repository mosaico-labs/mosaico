import os
import sys
from pathlib import Path
from typing import Optional, Tuple

import typer

from mosaicolabs.profiles import ProfileError, ProfileNotFoundError, ProfileStore
from mosaicolabs_cli.utils.config import error_console
from mosaicolabs_cli.utils.env import MosaicoEnv
from mosaicolabs_cli.utils.mosaico_profile import MosaicoProfile
from mosaicolabs_cli.utils.output import (
    Field,
    NoHeaderOption,
    OutputFormat,
    OutputOption,
    Record,
    fields_help,
    render,
    resolve_output,
)

_OK = "ok"
_WARNING = "warning"
_ERROR = "error"

_CONNECT_TIMEOUT_S = 5
"""Seconds to wait for the server to answer."""

_STATUS_STYLES = {_OK: "green", _WARNING: "yellow", _ERROR: "red"}

_FIELDS = [
    Field("check", "str", "Name of the check: config, profile or server."),
    Field(
        "status",
        "str",
        "Result of the check: ok, warning or error.",
        style=_STATUS_STYLES.get,
    ),
    Field("detail", "str", "What the check found, and how to fix it if it failed."),
]

HELP = (
    "Check the configuration file, the active profile and the connection to "
    "the server.\n\n"
    + fields_help(_FIELDS)
    + "\n\nExits with code 1 if a check fails. The API key is never printed."
)
"""Help of the doctor command."""


def _record(check: str, status: str, detail: str) -> Record:
    return {"check": check, "status": status, "detail": detail}


def _check_config() -> Record:
    path = ProfileStore().path
    if not path.exists():
        return _record("config", _OK, f"There is no configuration file at {path}.")
    try:
        ProfileStore(path).list()
    except ProfileError as e:
        return _record("config", _ERROR, str(e))
    if os.name == "posix" and path.stat().st_mode & 0o077:
        return _record(
            "config",
            _WARNING,
            f"Other users can read the configuration file {path}, which may "
            f"hold API keys. Run chmod 600 {path}.",
        )
    return _record("config", _OK, f"The configuration file is {path}.")


def _check_profile(
    profile_name: Optional[str],
) -> Tuple[Record, Optional[MosaicoProfile]]:
    try:
        profile = MosaicoProfile.resolve(profile_name=profile_name)
    except ProfileNotFoundError as e:
        detail = f"{e}. Run mosaico profile ls to list the profiles."
        return _record("profile", _ERROR, detail), None
    except ProfileError:
        detail = "Not checked, because the configuration file cannot be read."
        return _record("profile", _ERROR, detail), None
    if not profile.host:
        return (
            _record(
                "profile",
                _ERROR,
                "No server is configured. Add a profile with mosaico profile add, "
                f"or set {MosaicoEnv.DAEMON_URL.value}.",
            ),
            None,
        )

    if os.getenv(MosaicoEnv.DAEMON_URL.value):
        source = MosaicoEnv.DAEMON_URL.value
    else:
        source = f"Profile {profile.name}"
    tls = "with TLS" if profile.tls or profile.cert_path else "without TLS"
    api_key = "is set" if profile.api_key else "is not set"
    detail = (
        f"{source} connects to {profile.host}:{profile.port} {tls}. "
        f"The API key {api_key}."
    )
    if profile.cert_path and not Path(profile.cert_path).is_file():
        detail += f" The CA certificate {profile.cert_path} does not exist."
        return _record("profile", _ERROR, detail), None
    return _record("profile", _OK, detail), profile


def _check_server(profile: Optional[MosaicoProfile]) -> Record:
    if profile is None:
        return _record(
            "server", _ERROR, "Not checked, because the profile is not valid."
        )

    from mosaicolabs import MosaicoClient

    try:
        with MosaicoClient.connect(
            host=profile.host,
            port=profile.port,
            api_key=profile.api_key,
            tls_cert_path=profile.tls_cert_path,
            enable_tls=profile.enable_tls,
            timeout=_CONNECT_TIMEOUT_S,
        ) as client:
            version = client.info().version
    except (OSError, ValueError) as e:
        detail = f"Cannot connect to {profile.host}:{profile.port}: {_reason(e)}"
        return _record("server", _ERROR, detail)
    return _record("server", _OK, f"The server runs mosaicod {version}.")


def _reason(error: BaseException) -> str:
    """Return the message of the innermost error, which names the actual cause.

    The client wraps the network error twice, adding a line each time.
    """
    while error.__cause__ or error.__context__:
        error = error.__cause__ or error.__context__
    message = str(error).splitlines()[0]
    # Flight errors read "Flight returned <kind> error, with message: <message>".
    return message.split("with message: ", 1)[-1]


def doctor(
    ctx: typer.Context,
    output: OutputOption = None,
    no_header: NoHeaderOption = False,
) -> None:
    """Run the checks and print one record per check.

    Args:
        ctx (typer.Context): The command context. Its parent holds the
            `--profile` option.
        output (Optional[OutputFormat]): The output format.
        no_header (bool): Whether to omit the header row.

    Raises:
        typer.Exit: With code 1 if a check fails.
    """
    output = resolve_output(output)
    profile_name = ctx.parent.params.get("profile_name") if ctx.parent else None

    config = _check_config()
    profile_record, profile = _check_profile(profile_name)

    spinner = error_console.status("[bold cyan]Connecting to the server...")
    if profile is not None and output == OutputFormat.TABLE and sys.stdout.isatty():
        spinner.start()
    try:
        server = _check_server(profile)
    finally:
        spinner.stop()

    records = [config, profile_record, server]
    render(records, _FIELDS, output, header=not no_header)
    sys.stdout.flush()

    statuses = {record["status"] for record in records}
    if _ERROR in statuses:
        error_console.print("\n[red]Some checks failed. See their detail.[/red]")
        raise typer.Exit(code=1)
    if _WARNING in statuses:
        error_console.print(
            "\n[yellow]Some checks have warnings. See their detail.[/yellow]"
        )
