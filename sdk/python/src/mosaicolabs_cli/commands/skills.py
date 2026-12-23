"""
`mosaico skills`: instructions for AI agents on how to use the CLI.
"""

import sys
from typing import Callable

import typer
from typing_extensions import Annotated

from mosaicolabs_cli.skills.agents import (
    Agent,
    Scope,
    one_agent_per_folder,
    skill_folder,
)
from mosaicolabs_cli.skills.content import SKILL_FILE, package_files
from mosaicolabs_cli.skills.installer import (
    SkillState,
    cli_version,
    install_skill,
    read_manifest,
    skill_state,
)
from mosaicolabs_cli.skills.staleness import install_command, warn_if_stale
from mosaicolabs_cli.utils.config import print_message, print_warning
from mosaicolabs_cli.utils.errors import error_message
from mosaicolabs_cli.utils.help import MosaicoCommand, MosaicoGroup, examples_help

EXIT_CONFIRMATION_NEEDED = 2
"""Exit code when a confirmation is needed and there is no terminal to ask on."""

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
        "other guides to read for each task. Nothing is written to disk, except by "
        "`install`."
    ),
    epilog=examples_help(
        ("Read the main instructions", "mosaico skills"),
        ("Read the guide to finding and reading data", "mosaico skills queries"),
        ("Make the skill always available to Claude Code", "mosaico skills install"),
    ),
)


@app.callback()
def print_skill(ctx: typer.Context) -> None:
    if ctx.invoked_subcommand != "install":
        warn_if_stale()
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


@app.command(
    name="install",
    cls=MosaicoCommand,
    epilog=examples_help(
        (
            "Install the skill for Claude Code, for the current user",
            "mosaico skills install",
        ),
        (
            "Install it in the current project, for every supported agent",
            "mosaico skills install --agent all --scope project",
        ),
        ("Update it without being asked to confirm", "mosaico skills install --yes"),
    ),
)
def install(
    agent: Annotated[
        Agent, typer.Option("--agent", help="Agent to install the skill for.")
    ] = Agent.CLAUDE,
    scope: Annotated[
        Scope,
        typer.Option(
            "--scope",
            help="Install in the personal folder of the user or in the current project.",
        ),
    ] = Scope.USER,
    yes: Annotated[
        bool,
        typer.Option("--yes", "-y", help="Replace an installed skill without asking."),
    ] = False,
) -> None:
    """
    Copy the skill to the folder where an AI agent looks for it.

    Run it again after updating the CLI, or to repair the installed skill. A skill that was modified by hand is kept as `mosaico.bak`, next to the new one.

    It exits with 2, without writing, when it needs a confirmation and there is no terminal to ask on.
    """
    codes = [_install_for(target, scope, yes) for target in one_agent_per_folder(agent)]
    if any(codes):
        raise typer.Exit(code=1 if 1 in codes else EXIT_CONFIRMATION_NEEDED)


def _install_for(agent: Agent, scope: Scope, yes: bool) -> int:
    """Install the skill for one agent and return the exit code."""
    folder = skill_folder(agent, scope)
    try:
        state = skill_state(folder)
        manifest = read_manifest(folder)
        version = cli_version()

        if state is SkillState.CURRENT:
            if manifest is None or manifest.version != version:
                install_skill(folder)
            print_message(f"The Mosaico skill in {folder} is up to date")
            return 0

        if state is not SkillState.ABSENT and not yes:
            if state is SkillState.OUTDATED and manifest is not None:
                reason = (
                    f"The Mosaico skill in {folder} is version {manifest.version}, "
                    f"the CLI is version {version}."
                )
            else:
                reason = (
                    f"The Mosaico skill in {folder} has changes that were not made by "
                    "the CLI. They will be kept in a backup."
                )
            print_warning(reason)
            if not sys.stdin.isatty():
                print_message(
                    f"To replace it, run: {install_command(agent, scope)} --yes"
                )
                return EXIT_CONFIRMATION_NEEDED
            if not typer.confirm("Replace it?", err=True):
                print_message("Operation aborted.")
                return 0

        backup = install_skill(folder, backup=state is SkillState.MODIFIED)
    except OSError as e:
        print_message(f"Cannot install the skill in {folder}: {error_message(e)}")
        return 1

    print_message(f"Installed the Mosaico skill {version} in {folder}")
    if backup is not None:
        print_message(f"The previous skill is in {backup}")
    return 0
