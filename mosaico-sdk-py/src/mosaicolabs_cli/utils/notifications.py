"""Shared implementation of the `sequence notification` and `topic notification` commands."""

import csv
import sys
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Callable, Hashable, List, Optional

import typer
from rich.table import Table

from mosaicolabs_cli.utils.config import OutputFormat, console, error_console
from mosaicolabs_cli.utils.mosaico_profile import MosaicoProfile

if TYPE_CHECKING:
    from mosaicolabs import MosaicoClient
    from mosaicolabs.comm.notifications import Notification


@dataclass(frozen=True)
class NotificationTarget:
    """Resource whose notifications are listed or purged by a notification command."""

    kind: str
    """Singular resource name used in messages, e.g. 'sequence' or 'topic'."""

    parse_locator: Callable[[str], Optional[Hashable]]
    """Parses a locator into the key passed to the client calls, or None if invalid."""

    list_notifications: Callable[["MosaicoClient", Any], List["Notification"]]
    clear_notifications: Callable[["MosaicoClient", Any], None]

    format_locator: Callable[[Any], str] = str
    """Turns a parsed locator back into its display form."""


def resolve_locators(
    locators: Optional[List[str]], target: NotificationTarget
) -> tuple[List[Any], bool]:
    """
    Resolve locators from the arguments, falling back to stdin.

    Lines produced by `ls` in CSV mode ('name,tsmin,tsmax') are accepted: only the
    first field is used. Duplicates are dropped, keeping the first occurrence.

    Returns:
        The normalized locators and whether they were read from stdin.
    """
    from_stdin = False
    if not locators:
        if sys.stdin.isatty():
            error_console.print(
                f"[bold red]Error:[/bold red] No {target.kind} locators provided. "
                "Pass them as arguments or pipe them via stdin."
            )
            raise typer.Exit(code=1)
        locators = [line.strip() for line in sys.stdin if line.strip()]
        from_stdin = True

    resolved: List[Any] = []
    for raw in locators:
        name = raw.split(",", 1)[0].strip()
        locator = target.parse_locator(name)
        if locator is None:
            error_console.print(
                f"[bold red]Error:[/bold red] Invalid {target.kind} locator '{raw}'."
            )
            raise typer.Exit(code=1)
        if locator not in resolved:
            resolved.append(locator)

    if not resolved:
        error_console.print(
            f"[bold red]Error:[/bold red] No {target.kind} locators received."
        )
        raise typer.Exit(code=1)

    return resolved, from_stdin


def _connect(profile: MosaicoProfile) -> "MosaicoClient":
    from mosaicolabs import MosaicoClient

    return MosaicoClient.connect(
        host=profile.host,
        port=profile.port,
        api_key=profile.api_key,
        tls_cert_path=profile.tls_cert_path,
        enable_tls=profile.enable_tls,
    )


def list_notifications(
    ctx: typer.Context,
    target: NotificationTarget,
    locators: Optional[List[str]],
    output: Optional[OutputFormat],
) -> None:
    """List the notifications of the given resources."""
    resolved, _ = resolve_locators(locators, target)
    profile: MosaicoProfile = ctx.obj

    spinner = console.status("[bold cyan]Fetching notifications...")
    if sys.stdout.isatty():
        spinner.start()

    rows = []
    failed = False
    try:
        with _connect(profile) as client:
            for locator in resolved:
                name = target.format_locator(locator)
                try:
                    notifications = target.list_notifications(client, locator)
                except Exception as e:
                    error_console.print(
                        f"[bold red]Error:[/bold red] Could not list notifications "
                        f"for {target.kind} '{name}': {e}"
                    )
                    failed = True
                    continue
                for n in notifications:
                    rows.append(
                        (
                            name,
                            n.type.value,
                            n.created_datetime.isoformat(),
                            n.message,
                        )
                    )
    finally:
        spinner.stop()

    if not output:
        output = OutputFormat.TABLE if sys.stdout.isatty() else OutputFormat.CSV

    if output == OutputFormat.TABLE:
        if not rows:
            console.print("No notifications found.")
        else:
            table = Table(
                title=f"Mosaico {target.kind.capitalize()} Notifications",
                title_style="bold magenta",
                header_style="bold cyan",
                box=None,
                padding=(0, 2),
            )
            table.add_column("Locator", style="bold white", no_wrap=True)
            table.add_column("Type", style="red")
            table.add_column("Created", style="green")
            table.add_column("Message", style="white")
            for row in rows:
                table.add_row(*row)
            console.print(table)
    else:
        # The locator comes first so the output can be piped into `purge`.
        writer = csv.writer(sys.stdout, lineterminator="\n")
        writer.writerows(rows)
        sys.stdout.flush()

    if failed:
        raise typer.Exit(code=1)


def purge_notifications(
    ctx: typer.Context,
    target: NotificationTarget,
    locators: Optional[List[str]],
    force: bool,
) -> None:
    """Delete the notifications of the given resources, asking first unless forced."""
    resolved, from_stdin = resolve_locators(locators, target)
    profile: MosaicoProfile = ctx.obj

    if not force:
        if from_stdin:
            error_console.print(
                "[bold red]Error:[/bold red] Locators were read from stdin, so there "
                "is no terminal to confirm on. Use --force to purge without confirmation."
            )
            raise typer.Exit(code=1)
        listed = "\n".join(f"  {target.format_locator(loc)}" for loc in resolved)
        confirm = typer.confirm(
            f"Purge all notifications of {len(resolved)} {target.kind}(s)?\n{listed}\n"
        )
        if not confirm:
            console.print("[yellow]Operation aborted.[/yellow]")
            return

    failed = False
    with _connect(profile) as client:
        for locator in resolved:
            name = target.format_locator(locator)
            try:
                target.clear_notifications(client, locator)
            except Exception as e:
                error_console.print(
                    f"[bold red]Error:[/bold red] Could not purge notifications "
                    f"for {target.kind} '{name}': {e}"
                )
                failed = True
                continue
            console.print(
                f"[bold green]Purged:[/bold green] notifications of {target.kind} "
                f"[yellow]'{name}'[/yellow]"
            )

    if failed:
        raise typer.Exit(code=1)
