from typing import Optional

import typer

from mosaicolabs_cli.commands import (
    examples,
    extension,
    extract,
    inject,
    profile,
    sequence,
    topic,
)
from mosaicolabs_cli.commands.extension import MosaicoRouter
from mosaicolabs_cli.utils.env import MosaicoEnv
from mosaicolabs_cli.utils.mosaico_profile import MosaicoProfile

app = typer.Typer(
    cls=MosaicoRouter,
    help="Work with the Mosaico platform from the command line.",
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
    ctx.obj = MosaicoProfile.resolve(profile_name=profile_name)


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
    examples.app,
    name="examples",
    help="Run the SDK examples against the server of the active profile.",
)
app.add_typer(
    extension.app,
    name="extension",
    help="Manage and list external installed extensions.",
)

if __name__ == "__main__":
    app()
