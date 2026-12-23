"""The skill that comes with the package: the instructions for AI agents."""

from importlib.resources import files
from importlib.resources.abc import Traversable
from pathlib import Path
from typing import Dict, Union

SKILL_NAME = "mosaico"
"""Name of the skill, which must also be the name of its folder."""

SKILL_FILE = "SKILL.md"
"""File with the main instructions of the skill."""


def package_files() -> Dict[str, bytes]:
    """Read the files of the skill.

    Returns:
        Dict[str, bytes]: The content of each file, by its path in the skill folder.
    """
    return read_files(files("mosaicolabs_cli") / "skills" / "data" / SKILL_NAME)


def read_files(folder: Union[Path, Traversable], prefix: str = "") -> Dict[str, bytes]:
    """Read every file of a folder, subfolders included.

    Args:
        folder (Union[Path, Traversable]): The folder.
        prefix (str): Text added before the path of each file.

    Returns:
        Dict[str, bytes]: The content of each file, by its path in the folder.
    """
    contents: Dict[str, bytes] = {}
    for entry in folder.iterdir():
        if entry.is_dir():
            contents.update(read_files(entry, f"{prefix}{entry.name}/"))
        else:
            contents[prefix + entry.name] = entry.read_bytes()
    return contents
