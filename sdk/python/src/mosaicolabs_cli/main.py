import os
import sys
from typing import Optional

import typer

from mosaicolabs_cli.commands import (
    examples,
    extension,
    extract,
    inject,
    profile,
    sequence,
    skills,
    topic,
    watchdog,
)
from mosaicolabs_cli.commands.extension import MosaicoRouter
from mosaicolabs_cli.skills.staleness import warn_if_stale
from mosaicolabs_cli.utils.config import print_message
from mosaicolabs_cli.utils.env import MosaicoEnv
from mosaicolabs_cli.utils.errors import error_message
from mosaicolabs_cli.utils.help import AGENT_HINT
from mosaicolabs_cli.utils.mosaico_profile import MosaicoProfile

app = typer.Typer(
    cls=MosaicoRouter,
    help="Work with the Mosaico platform from the command line.",
    epilog=AGENT_HINT,
    no_args_is_help=True,
    rich_markup_mode=None,
    pretty_exceptions_enable=False,
)


@app.callback()
def main_callback(
    ctx: typer.Context,
    profile_name: Optional[str] = typer.Option(
        None,
        "--profile",
        envvar=MosaicoEnv.PROFILE.value,
        help="Connection profile to use.",
    ),
):
    """
    Resolve the Mosaico connection profile before any command runs.
    """
    # The instructions must be readable even when the profiles are not valid.
    if ctx.invoked_subcommand == "skills":
        return
    warn_if_stale()
    ctx.obj = MosaicoProfile.resolve(profile_name=profile_name)


app.add_typer(
    skills.app,
    name="skills",
    short_help=(
        "Instructions for AI agents on how to use this CLI. Read this before starting."
    ),
)
app.add_typer(profile.app, name="profile", help="Manage connection profiles.")
app.add_typer(sequence.app, name="sequence", help="Manage and list sequences.")
app.add_typer(topic.app, name="topic", help="Manage and list topics.")
app.add_typer(
    inject.app, name="inject", help="Inject ROS bags and MCAP files into Mosaico."
)
app.add_typer(
    extract.app,
    name="extract",
    help="Extract sequences from Mosaico as ROS bags or MCAP files.",
)
app.add_typer(
    watchdog.app,
    name="watchdog",
    help="Watch a folder and inject its MCAP and ROS bag files into Mosaico.",
)
app.add_typer(
    examples.app,
    name="examples",
    help="Run the SDK examples against the server of the active profile.",
)
app.add_typer(
    extension.app,
    name="extension",
    help="Manage and list external installed extensions.",
)


def main() -> None:
    """Run the CLI, printing an unexpected error on one line instead of a traceback.

    Set `MOSAICO_DEBUG` to any value to get the full traceback instead.

    Raises:
        SystemExit: With code 1 after printing an unexpected error.
    """
    try:
        app()
    except Exception as e:
        if os.getenv(MosaicoEnv.DEBUG.value):
            raise
        print_message(error_message(e))
        sys.exit(1)


if __name__ == "__main__":
    main()
