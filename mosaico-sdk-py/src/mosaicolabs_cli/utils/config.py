from typing import Any, Dict, List

from rich.console import Console
from rich.markup import escape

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
