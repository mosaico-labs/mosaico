import os
import shutil
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import click
import typer

from mosaicolabs_cli.utils.config import print_message
from mosaicolabs_cli.utils.help import AGENT_HINT, MosaicoCommand, MosaicoGroup
from mosaicolabs_cli.utils.output import (
    Field,
    NoHeaderOption,
    OutputOption,
    fields_help,
    render,
    resolve_output,
)

app = typer.Typer(cls=MosaicoGroup, no_args_is_help=True)

# Typer does not export the class of its usage errors, only this subclass of it.
_UsageError = typer.BadParameter.__mro__[1]


@contextmanager
def _agent_hint() -> Iterator[None]:
    """End the message of a usage error with the hint for AI agents."""
    try:
        yield
    except _UsageError as error:
        show = error.show

        def show_with_hint(file=None) -> None:
            show(file)
            typer.echo(AGENT_HINT, file=file, err=True)

        # Without arguments, `mosaico` shows its help page, which has the hint.
        if AGENT_HINT not in error.message:
            error.show = show_with_hint
        raise


class MosaicoRouter(MosaicoGroup):
    """Custom TyperGroup to dynamically discover and execute external plugins."""

    def make_context(self, *args, **kwargs):
        with _agent_hint():
            return super().make_context(*args, **kwargs)

    def invoke(self, ctx):
        with _agent_hint():
            return super().invoke(ctx)

    def get_command(self, ctx, cmd_name: str):
        core_cmd = super().get_command(ctx, cmd_name)
        if core_cmd is not None:
            return core_cmd

        ext_binary = f"mosaico-{cmd_name}"
        if shutil.which(ext_binary):

            @click.command(
                name=cmd_name,
                context_settings=dict(
                    ignore_unknown_options=True,
                    allow_extra_args=True,
                    allow_interspersed_args=False,
                ),
                add_help_option=False,
            )
            @click.pass_context
            def dynamic_extension(sub_ctx):
                args = sub_ctx.args
                env = os.environ.copy()
                profile = sub_ctx.find_root().obj
                if profile is not None:
                    env.update(profile.to_env())
                try:
                    result = subprocess.run([ext_binary] + args, env=env)
                    sys.exit(result.returncode)
                except Exception as e:
                    print_message(f"Cannot run extension '{ext_binary}': {e}")
                    sys.exit(1)

            return dynamic_extension

        return None


def discover_extensions() -> dict[str, str]:
    """
    Scans the system PATH to discover all executable files prefixed with 'mosaico-'.
    Returns a dictionary mapping the extension name to its absolute binary path.
    """
    extensions = {}

    path_env = os.getenv("PATH", "")

    path_separator = ";" if os.name == "nt" else ":"

    for path_dir in path_env.split(path_separator):
        if not path_dir:
            continue

        dir_path = Path(path_dir)

        if not dir_path.is_dir():
            continue

        try:
            for item in dir_path.iterdir():
                if item.name.startswith("mosaico-") and item.is_file():
                    if os.access(item, os.X_OK):
                        ext_name = item.name.replace("mosaico-", "", 1)

                        if ext_name not in extensions:
                            extensions[ext_name] = str(item.absolute())
        except (PermissionError, FileNotFoundError):
            continue

    return dict(sorted(extensions.items()))


_LS_FIELDS = [
    Field("name", "str", "Extension name, used as `mosaico <name>`."),
    Field("binary", "str", "Name of the executable."),
    Field("path", "str", "Absolute path of the executable."),
]


@app.command(
    name="ls",
    cls=MosaicoCommand,
    help="List the extensions found in $PATH.",
    epilog=fields_help(_LS_FIELDS),
)
def list_extensions(
    output: OutputOption = None,
    no_header: NoHeaderOption = False,
):
    extensions = discover_extensions()

    if not extensions:
        print_message(
            "no extensions found in $PATH; an extension is an executable named "
            "mosaico-<command>"
        )

    records = [
        {"name": name, "binary": f"mosaico-{name}", "path": path}
        for name, path in extensions.items()
    ]
    render(
        records,
        _LS_FIELDS,
        resolve_output(output),
        header=not no_header,
    )
