import typer

from mosaicolabs_cli.commands import lerobot, mcap, ros, ulog
from mosaicolabs_cli.utils.help import MosaicoCommand, MosaicoGroup

app = typer.Typer(cls=MosaicoGroup, no_args_is_help=True)

app.command(name="ros", cls=MosaicoCommand)(ros.inject)
app.command(name="mcap", cls=MosaicoCommand)(mcap.inject)
app.command(name="lerobot", cls=MosaicoCommand)(lerobot.inject)
app.command(name="ulog", cls=MosaicoCommand)(ulog.inject)
