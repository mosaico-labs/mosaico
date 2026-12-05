from typing import NoReturn, Optional

import typer

from mosaicolabs.profiles import (
    Profile,
    ProfileError,
    ProfileNotFoundError,
    ProfileStore,
)
from mosaicolabs_cli.utils.config import console, error_console
from mosaicolabs_cli.utils.env import DEFAULT_MOSAICO_PORT
from mosaicolabs_cli.utils.help import MosaicoCommand, MosaicoGroup
from mosaicolabs_cli.utils.output import (
    Field,
    NoHeaderOption,
    OutputOption,
    fields_help,
    render,
    resolve_output,
)

app = typer.Typer(cls=MosaicoGroup, no_args_is_help=True)


def _fail(error: Exception) -> NoReturn:
    error_console.print(f"[bold red]Error:[/bold red] {error}")
    raise typer.Exit(code=1)


@app.command(name="add", cls=MosaicoCommand)
def add_profile(
    name: str = typer.Argument(..., help="Unique name for the new connection profile."),
    is_default: bool = typer.Option(
        False, "--default", help="Set this profile as the default fallback option."
    ),
    interactive: bool = typer.Option(
        True, "--interactive/--no-interactive", help="Toggle interactive prompt inputs."
    ),
    host: Optional[str] = typer.Option(
        None, "--host", help="Mosaico server host name or IP address."
    ),
    port: Optional[int] = typer.Option(
        None,
        "--port",
        help="Mosaico server port. Leave empty for default when running interactively.",
    ),
    api_key: Optional[str] = typer.Option(
        None, "--api-key", help="Authentication API key."
    ),
    tls: bool = typer.Option(
        False, "--tls/--no-tls", help="Enable TLS for this connection."
    ),
    cert_path: Optional[str] = typer.Option(
        None, "--cert-path", help="Path to custom TLS CA certificate (optional)."
    ),
    force: bool = typer.Option(
        False,
        "--force",
        "-f",
        help="Force overwrite of an existing profile in non-interactive mode.",
    ),
):
    """
    Add or update a connection profile inside the configuration file.
    """

    store = ProfileStore()
    try:
        exists = any(p.name == name for p in store.list())
    except ProfileError as e:
        _fail(e)

    if interactive:
        if not host:
            host = typer.prompt("Mosaico Server Host", type=str)
        if port is None:
            port_input = typer.prompt(
                f"Mosaico Server Port (leave empty for {DEFAULT_MOSAICO_PORT})",
                default=str(DEFAULT_MOSAICO_PORT),
                type=int,
            )
            port = int(port_input)
        if not api_key:
            api_key = typer.prompt("API Key", hide_input=True, default="", type=str)
        if not tls:
            tls = typer.confirm("Enable TLS?", default=False)
        if tls and not cert_path:
            cert_path = typer.prompt(
                "TLS CA Certificate Path (optional, press Enter to skip)",
                default="",
                type=str,
            )
    else:
        if not host:
            error_console.print(
                "[bold red]Error:[/bold red] `--host` is strictly required in non-interactive mode."
            )
            raise typer.Exit(code=1)

    if exists:
        if interactive:
            overwrite = typer.confirm(f"Profile '{name}' already exists. Overwrite?")
            if not overwrite:
                console.print("[yellow]Operation aborted.[/yellow]")
                return
        elif not force:
            error_console.print(
                f"[bold red]Error:[/bold red] Profile [yellow]'{name}'[/yellow] already exists. "
                f"Use `--force` to overwrite."
            )
            raise typer.Exit(code=1)

    try:
        profile = Profile(
            name=name,
            host=host or "",
            port=port,
            api_key=api_key or "",
            tls=tls,
            cert_path=cert_path or "",
            default=is_default,
        )
        saved = store.add(profile, overwrite=True)
    except (ProfileError, ValueError) as e:
        _fail(e)

    console.print(
        f"[bold green]Success:[/bold green] Profile [yellow]'{name}'[/yellow] saved to {store.path}"
    )
    if saved.default:
        console.print(
            f"Profile [yellow]'{name}'[/yellow] has been configured as your active default."
        )


@app.command(name="remove", cls=MosaicoCommand)
def remove_profile(
    name: str = typer.Argument(..., help="The name of the profile you want to remove."),
    force: bool = typer.Option(
        False, "--force", "-f", help="Skip confirmation prompt before deleting."
    ),
):
    """
    Remove a connection profile from the configuration file.
    """
    store = ProfileStore()
    try:
        store.get(name)
    except ProfileNotFoundError:
        error_console.print(
            f"[bold red]Error:[/bold red] Profile [yellow]'{name}'[/yellow] does not exist. "
            f"Use `mosaico profile ls` to see available profiles."
        )
        raise typer.Exit(code=1)
    except ProfileError as e:
        _fail(e)

    if not force:
        confirm = typer.confirm(f"Are you sure you want to delete profile '{name}'?")
        if not confirm:
            console.print("[yellow]Operation aborted.[/yellow]")
            return

    try:
        promoted = store.remove(name)
    except ProfileError as e:
        _fail(e)

    console.print(
        f"[bold green]Success:[/bold green] Profile [yellow]'{name}'[/yellow] removed."
    )
    if promoted:
        console.print(
            f"[info]Notice:[/info] Deleted profile was the default. "
            f"Profile [yellow]'{promoted.name}'[/yellow] has been automatically set as the new default."
        )


_LS_FIELDS = [
    Field("name", "str", "Profile name."),
    Field("host", "str", "Host of the daemon."),
    Field("port", "int", "Port of the daemon."),
    Field(
        "default",
        "bool",
        "Whether this is the default profile.",
        human=lambda is_default: "*" if is_default else "",
        style=lambda is_default: "green" if is_default else None,
    ),
]


@app.command(
    name="ls",
    cls=MosaicoCommand,
    help="List the configured profiles. The API key is never printed.",
    epilog=fields_help(_LS_FIELDS),
)
def list_profiles(
    output: OutputOption = None,
    no_header: NoHeaderOption = False,
):
    try:
        profiles = ProfileStore().list()
    except ProfileError as e:
        _fail(e)

    if not profiles:
        error_console.print(
            "[yellow]No profiles configured yet.[/yellow] Use `mosaico profile add` to create one."
        )

    records = [
        {"name": p.name, "host": p.host, "port": p.port, "default": p.default}
        for p in profiles
    ]
    render(
        records,
        _LS_FIELDS,
        resolve_output(output),
        header=not no_header,
    )


@app.command(name="default", cls=MosaicoCommand)
def set_default_profile(
    name: str = typer.Argument(
        ..., help="The name of the profile you want to set as default."
    ),
):
    """
    Switch the active default profile to the one specified.
    """
    store = ProfileStore()
    try:
        is_default = store.get(name).default
    except ProfileNotFoundError:
        error_console.print(
            f"[bold red]Error:[/bold red] Profile [yellow]'{name}'[/yellow] does not exist. "
            f"Use `mosaico profile ls` to see available profiles."
        )
        raise typer.Exit(code=1)
    except ProfileError as e:
        _fail(e)

    if is_default:
        console.print(
            f"Profile [yellow]'{name}'[/yellow] is already set as the default."
        )
        return

    try:
        store.set_default(name)
    except ProfileError as e:
        _fail(e)

    console.print(
        f"[bold green]Success:[/bold green] Switched active profile to [yellow]'{name}'[/yellow]."
    )
