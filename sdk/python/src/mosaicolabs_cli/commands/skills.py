"""
`mosaico skills`: instructions for AI agents on how to use the CLI.
"""

from typing import Callable

import typer

from mosaicolabs_cli.skills.content import SKILL_FILE, package_files
from mosaicolabs_cli.utils.help import MosaicoCommand, MosaicoGroup, examples_help

REFERENCES = {
    "profiles": "Print the guide to connections: profiles, TLS, API keys and errors.",
    "queries": "Print the guide to finding recordings and reading their messages.",
    "ingestion": "Print the guide to injecting recordings and extracting them to files.",
}
"""The files in the `references` folder of the skill, with the help of their command."""

app = typer.Typer(
    cls=MosaicoGroup,
    invoke_without_command=True,
    help=(
        "Print the instructions for AI agents on how to use this CLI, in Markdown. "
        "Read them before starting.\n\n"
        "Without a command, the main instructions are printed. They say which of the "
        "other guides to read for each task."
    ),
    epilog=examples_help(
        ("Read the main instructions", "mosaico skills"),
        ("Read the guide to finding and reading data", "mosaico skills queries"),
    ),
)


@app.callback()
def print_skill(ctx: typer.Context) -> None:
    if ctx.invoked_subcommand is None:
        _print_file(SKILL_FILE)


def _print_file(name: str) -> None:
    typer.echo(package_files()[name].decode(), nl=False)


def _make_command(name: str) -> Callable[[], None]:
    def command() -> None:
        _print_file(f"references/{name}.md")

    return command


for _name, _help in REFERENCES.items():
    app.command(name=_name, cls=MosaicoCommand, help=_help)(_make_command(_name))
