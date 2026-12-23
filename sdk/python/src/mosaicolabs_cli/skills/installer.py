"""Copying the skill from the package to the folder of an agent."""

import hashlib
import json
import tempfile
from dataclasses import dataclass
from enum import Enum
from importlib.metadata import version
from pathlib import Path
from typing import Dict, Optional

from mosaicolabs_cli.skills.content import SKILL_FILE, package_files, read_files

MANIFEST_FILE = ".mosaico-skill.json"
"""File written in an installed skill, with its version and the hash of its files."""

_IGNORED_FILES = (MANIFEST_FILE, ".DS_Store")


class SkillState(Enum):
    """How an installed skill compares to the one in the package."""

    ABSENT = "absent"
    CURRENT = "current"
    OUTDATED = "outdated"
    MODIFIED = "modified"


@dataclass(frozen=True)
class Manifest:
    """What the CLI recorded when it installed a skill.

    Attributes:
        version (str): Version of the CLI that installed the skill.
        sha256 (str): Hash of the files it wrote.
    """

    version: str
    sha256: str


def cli_version() -> str:
    """Get the version of the CLI.

    Returns:
        str: The version of the installed `mosaicolabs` package.
    """
    return version("mosaicolabs")


def read_manifest(folder: Path) -> Optional[Manifest]:
    """Read what the CLI recorded when it installed a skill.

    Args:
        folder (Path): The folder of the skill.

    Returns:
        Optional[Manifest]: The recorded version and hash, or `None` if the file is
            missing or not valid.
    """
    try:
        data = json.loads((folder / MANIFEST_FILE).read_bytes())
        return Manifest(version=str(data["version"]), sha256=str(data["sha256"]))
    except (OSError, ValueError, KeyError, TypeError):
        return None


def skill_state(folder: Path) -> SkillState:
    """Compare an installed skill with the one in the package.

    Args:
        folder (Path): The folder of the installed skill.

    Returns:
        SkillState: `CURRENT` if the files are the same, `OUTDATED` if they are the
            ones another version of the CLI wrote, `MODIFIED` if anything else
            changed them.

    Raises:
        OSError: If the folder cannot be read.
    """
    if not folder.exists():
        return SkillState.ABSENT
    installed = _hash(read_files(folder))
    if installed == _hash(package_files()):
        return SkillState.CURRENT
    manifest = read_manifest(folder)
    if manifest is not None and manifest.sha256 == installed:
        return SkillState.OUTDATED
    return SkillState.MODIFIED


def install_skill(folder: Path, *, backup: bool = False) -> Optional[Path]:
    """Copy the skill of the package to a folder, replacing what is there.

    The files are first written to a temporary folder, so a failure leaves the
    previous skill as it was. If `folder` is a link, the folder it points to is
    replaced and the link is kept.

    Args:
        folder (Path): The folder of the skill.
        backup (bool): Whether to keep the previous skill as `mosaico.bak`, next to
            the new one.

    Returns:
        Optional[Path]: The folder of the backup, or `None` if there is none.

    Raises:
        OSError: If the skill cannot be written, or a backup already exists.
    """
    folder = folder.resolve()
    saved = folder.with_name(f"{folder.name}.bak") if backup else None
    if saved is not None and saved.exists():
        raise FileExistsError(f"{saved} already exists, move it or delete it first")
    folder.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        prefix=".mosaico-", dir=folder.parent
    ) as temporary:
        staged = Path(temporary) / "new"
        _write_files(staged)
        if not folder.exists():
            staged.rename(folder)
            return None
        previous = saved or Path(temporary) / "old"
        folder.rename(previous)
        try:
            staged.rename(folder)
        except BaseException:
            previous.rename(folder)
            raise
    # Agents load every folder that holds a SKILL.md: without this rename they would
    # follow the backup too.
    if saved is not None and (saved / SKILL_FILE).exists():
        (saved / SKILL_FILE).rename(saved / f"{SKILL_FILE}.bak")
    return saved


def _hash(contents: Dict[str, bytes]) -> str:
    digest = hashlib.sha256()
    for name in sorted(contents):
        if Path(name).name in _IGNORED_FILES:
            continue
        digest.update(f"{name}\0{len(contents[name])}\0".encode())
        digest.update(contents[name])
    return digest.hexdigest()


def _write_files(folder: Path) -> None:
    contents = package_files()
    for name, content in contents.items():
        path = folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    manifest = {"version": cli_version(), "sha256": _hash(contents)}
    (folder / MANIFEST_FILE).write_text(json.dumps(manifest, indent=2) + "\n")
