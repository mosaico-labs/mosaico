import time
from typing import Any, Dict, List

from rich.console import Console, ConsoleOptions, RenderResult
from rich.live import Live
from rich.markup import escape
from rich.spinner import Spinner
from rich.text import Text

console = Console()
error_console = Console(stderr=True)


def print_message(message: str) -> None:
    """Print an error, a confirmation or a hint on stderr, as plain text.

    Like the GitHub CLI, messages have no prefix such as `Error:` and no color.

    Args:
        message (str): The message, printed as is: square brackets are not
            read as rich markup.
    """
    error_console.print(escape(message), highlight=False, soft_wrap=True)


def print_warning(message: str) -> None:
    """Print a warning on stderr, in yellow on a terminal.

    Args:
        message (str): The warning, printed as is: square brackets are not
            read as rich markup.
    """
    error_console.print(
        f"[yellow]{escape(message)}[/yellow]", highlight=False, soft_wrap=True
    )


class _SpinnerLine:
    """A cyan spinner, a label and the time elapsed since it was created."""

    def __init__(self, label: str):
        self._label = label
        self._start = time.monotonic()
        self._spinner = Spinner("dots", style="cyan")

    def __rich_console__(
        self, console: Console, options: ConsoleOptions
    ) -> RenderResult:
        elapsed = Text(f"{time.monotonic() - self._start:.1f}s", style="dim")
        self._spinner.update(text=Text.assemble(self._label, " ", elapsed))
        yield self._spinner


def make_spinner(label: str) -> Live:
    """Create the spinner shown on stderr while a command waits for the server.

    It shows the label and the elapsed time, and disappears when stopped, so
    that the output takes its place. Call `start()` and `stop()` on it.

    Args:
        label (str): What the command is doing, such as `Querying sequences`.

    Returns:
        Live: The spinner, not started yet.
    """
    return Live(
        _SpinnerLine(label),
        console=error_console,
        transient=True,
        refresh_per_second=12,
    )


def _flatten_metadata(data: Dict[str, Any], prefix: str = "") -> List[str]:
    """Flatten nested metadata dict to dot-notation key=value pairs."""
    parts = []
    for key, value in data.items():
        full_key = f"{prefix}{key}" if not prefix else f"{prefix}.{key}"
        if isinstance(value, dict):
            parts.extend(_flatten_metadata(value, full_key))
        else:
            parts.append(f"{full_key}={value}")
    return parts
