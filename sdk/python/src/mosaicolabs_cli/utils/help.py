"""Help pages in the style of the GitHub CLI.

Sections have uppercase titles (USAGE, COMMANDS, FLAGS, ...), and every flag
shows its type in words, such as `--limit int`. Use `MosaicoGroup` as the
`cls` of every `typer.Typer` and `MosaicoCommand` as the `cls` of every
command.
"""

import inspect
import re
from typing import List, Optional, Sequence, Tuple

import typer
from typer.core import TyperCommand, TyperGroup

DOCS_URL = "https://docs.mosaico.dev/cli/commands"
"""The CLI reference, linked from every help page."""

ENV_DOCS_URL = (
    "https://docs.mosaico.dev/cli/profiles#overriding-with-environment-variables"
)
"""The environment variables reference, linked from the root help page."""

_COMPLETION_OPTIONS = ("install_completion", "show_completion")
_METAVAR = re.compile(r"\s<([^>]*)>$")
_TYPES = {"str": "string", "int": "int", "float": "float", "path": "path"}

AGENT_HINT = "AI agent? Run: mosaico skills"
"""Where an AI agent finds the instructions for the CLI."""

Row = Tuple[str, str]


def heading(title: str) -> str:
    """Format the title of a help section.

    Args:
        title (str): The title, such as `FIELDS`.

    Returns:
        str: The title in bold, followed by a newline. The bold is removed
            when the help is not written to a terminal.
    """
    return typer.style(title, bold=True) + "\n"


def examples_help(*examples: Row) -> str:
    """Format the EXAMPLES section of a command's help page.

    Pass the result as the `epilog` of the command, after any other section.

    Args:
        *examples (Row): The examples, each as what it does and the full command.

    Returns:
        str: The section, with each command under its description.
    """
    lines = [f"  # {description}\n  $ {command}" for description, command in examples]
    return heading("EXAMPLES") + "\n\n".join(lines)


def _flag_row(record: Row) -> Row:
    """Rewrite a flag as `-o, --output string`, with any choices in its description."""
    names, description = record
    match = _METAVAR.search(names)
    type_name = ""
    if match:
        names = names[: match.start()]
        metavar = match.group(1)
        if "|" in metavar:
            type_name = "string"
            description = _with_choices(description, metavar.split("|"))
        elif metavar.startswith("list["):
            type_name = _TYPES.get(metavar[5:-1], metavar[5:-1]) + "s"
        else:
            type_name = _TYPES.get(metavar, metavar)
    # Drop the legacy underscore spellings when a dashed one exists.
    parts = [name for name in names.split(", ") if "_" not in name] or [names]
    label = ", ".join(parts)
    if label.startswith("--"):
        # Align long-only flags with the long name of flags that have a short one.
        label = "    " + label
    if type_name:
        label = f"{label} {type_name}"
    return label, description


def _with_choices(description: str, choices: List[str]) -> str:
    """Add the choices after the first sentence of the description, as gh does."""
    listed = "|".join(choices) if len(choices) <= 6 else ", ".join(choices)
    first, dot, rest = description.partition(". ")
    if dot:
        return f"{first}: {{{listed}}}. {rest}"
    return f"{description.rstrip('.')}: {{{listed}}}"


def _argument_row(record: Row) -> Row:
    names, description = record
    return f"<{_METAVAR.sub('', names)}>", description


def _rows(
    ctx: typer.Context, params: Sequence, kind: str, skip: Sequence[str] = ()
) -> List[Row]:
    rows = []
    for param in params:
        if param.param_type_name != kind or param.name in skip:
            continue
        record = param.get_help_record(ctx)
        if record is None:
            continue
        rows.append(_flag_row(record) if kind == "option" else _argument_row(record))
    return rows


def _write_rows(formatter, title: str, rows: List[Row]) -> None:
    if not rows:
        return
    formatter.write(heading(title))
    with formatter.indentation():
        formatter.write_dl(rows, col_max=40, col_spacing=3)
    formatter.write("\n")


def _usage(command, ctx: typer.Context, is_group: bool) -> str:
    pieces = [ctx.command_path]
    if is_group:
        optional = command.invoke_without_command
        pieces.append("[<command>]" if optional else "<command>")
    for param in command.params:
        if param.param_type_name != "argument":
            continue
        name = f"<{param.name}>" + ("..." if param.nargs == -1 else "")
        pieces.append(name if param.required else f"[{name}]")
    pieces.append("[flags]")
    return " ".join(pieces)


def _format(
    command, ctx: typer.Context, formatter, commands: Optional[List[Row]] = None
) -> None:
    is_root = ctx.parent is None
    text = inspect.cleandoc(command.help or "").partition("\f")[0]
    if text:
        formatter.write_text(text)
        formatter.write("\n")

    formatter.write(heading("USAGE"))
    formatter.write(f"  {_usage(command, ctx, commands is not None)}\n\n")

    _write_rows(formatter, "ARGUMENTS", _rows(ctx, command.params, "argument"))
    if commands:
        _write_rows(formatter, "COMMANDS", commands)

    help_option = command.get_help_option(ctx)
    help_row = [("    --help", "Show help for command")] if help_option else []
    if is_root:
        _write_rows(formatter, "FLAGS", _rows(ctx, command.params, "option") + help_row)
    else:
        _write_rows(formatter, "FLAGS", _rows(ctx, command.params, "option"))
        root = ctx.find_root()
        inherited = _rows(root, root.command.params, "option", _COMPLETION_OPTIONS)
        _write_rows(formatter, "INHERITED FLAGS", inherited + help_row)

    if command.epilog:
        formatter.write(command.epilog.strip("\n") + "\n\n")

    formatter.write(heading("LEARN MORE"))
    formatter.write(
        "  Use `mosaico <command> <subcommand> --help` for more information about a command.\n"
        f"  Read the manual at {DOCS_URL}\n"
    )
    if is_root:
        formatter.write(f"  Environment variables are described at {ENV_DOCS_URL}\n")


class MosaicoCommand(TyperCommand):
    """A command whose help page follows the style of the GitHub CLI."""

    def format_help(self, ctx: typer.Context, formatter) -> None:
        """Write the help page of the command.

        Args:
            ctx (typer.Context): The context of the command.
            formatter: The help formatter to write to.
        """
        _format(self, ctx, formatter)


class MosaicoGroup(TyperGroup):
    """A group of commands whose help page follows the style of the GitHub CLI."""

    def format_help(self, ctx: typer.Context, formatter) -> None:
        """Write the help page of the group, listing its commands.

        Args:
            ctx (typer.Context): The context of the group.
            formatter: The help formatter to write to.
        """
        commands = []
        for name in self.list_commands(ctx):
            command = self.get_command(ctx, name)
            if command is not None and not command.hidden:
                commands.append((f"{name}:", command.get_short_help_str(limit=80)))
        _format(self, ctx, formatter, commands)
