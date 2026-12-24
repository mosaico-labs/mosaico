"""
File Sources for the Watchdog.

A File Source lists the candidate files of a location, subfolders included, and hides
whether that location is a local folder or an object store. Each file is described by an
immutable `FileRef`, which holds no content: `FileSource.get_local_path()` gives a local path
when the file has to be read.

- `LocalFileSource`: a local folder.
- `ObjectStoreFileSource`: an object store (not implemented yet).
"""

import os
import re
import time
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional, Protocol, Tuple


@dataclass(frozen=True)
class FileRef:
    """
    Immutable description of a candidate file found by a File Source. It holds no content.

    Only a File Source creates it. Two `FileRef` are the same file when their
    `relative_path` is equal: `uri`, `size` and `mtime_ns` are excluded from comparison and
    hashing, since size and modification time change between scans.
    """

    relative_path: str
    """Path relative to the monitored folder, with `/` as separator and the extension
    (e.g. `run_01/drive.mcap`). It is the key used by the `FileStateStore` and the base of
    the sequence name."""

    uri: str = field(compare=False)
    """Where the file is: a `file://` URI for local files (e.g.
    `file:///data/bags/run_01/drive.mcap`), or `s3://bucket/key` for object stores (not
    implemented yet). Use `FileSource.get_local_path()` to get a local path."""

    size: int = field(compare=False)
    """File size in bytes, at scan time."""

    mtime_ns: int = field(compare=False)
    """Last modification time, in nanoseconds since the Unix epoch, at scan time."""

    @property
    def name(self) -> str:
        """The file name, with extension: `run_01/drive.mcap` -> `drive.mcap`."""
        return self.relative_path.split("/")[-1] if self.relative_path else ""


class FileSource(Protocol):
    """
    Contract of a File Source: lists the candidate files of a local folder or an object
    store, and gives access to their content as local files.
    """

    def list_files(self) -> Iterable[FileRef]:
        """
        Lists the candidate files of the location, subfolders included.

        Returns:
            Iterable[FileRef]: One `FileRef` per candidate file.
        """
        ...

    def get_local_path(self, ref: FileRef) -> Path:
        """
        Returns a local path to read the file described by `ref`.

        A local source returns the path of the file itself. An object store source
        downloads the file to a staging folder and returns the path of the copy.

        Args:
            ref (FileRef): A `FileRef` returned by this source's `list_files()`.

        Returns:
            Path: A local path to the content of the file.
        """
        ...


def _compile_glob_pattern(glob_pattern: str) -> re.Pattern[str]:
    """
    Translates a glob pattern into a regular expression matched against a whole relative
    POSIX path (see `LocalFileSource.list_files()`).

    `*` and `?` stay inside one folder, and a `**` segment matches exactly one folder, so
    `"run_*/*.mcap"` matches `run_01/x.mcap` but not `a/b/run_01/x.mcap`, and `"**/*.mcap"`
    does not match `top.mcap`. Every other character is taken literally: the `.` of
    `"*.mcap"` is a dot, not "any character".

    Args:
        glob_pattern (str): The pattern, with `/` as separator (e.g. `"run_*/*.mcap"`).

    Returns:
        Pattern[str]: A pattern to match with `fullmatch()`.
    """
    segments = []

    for segment in glob_pattern.split("/"):
        if segment == "**":
            # One or more characters, none of them a separator: exactly one folder
            segments.append("[^/]+")
            continue

        segments.append(
            "".join(
                "[^/]*" if char == "*" else "[^/]" if char == "?" else re.escape(char)
                for char in segment
            )
        )

    return re.compile("/".join(segments))


class LocalFileSource:
    """
    `FileSource` for a local folder.

    Lists every file in `path_to_monitor` and, recursively, its subfolders, keeping only the
    files that:

    - are not hidden, i.e. whose name does not start with `.`;
    - have one of the supported extensions;
    - match `glob_pattern`, if set;
    - were last modified at least `min_file_age_s` seconds ago, if set, since a more recent
      file may still be being written.

    A hidden folder is not entered, so the files it holds are never listed, whatever their
    name and extension. A skipped file is not recorded anywhere, so it is evaluated again at
    the next scan.
    """

    def __init__(
        self,
        path_to_monitor: Path,
        accepted_extensions: Tuple[str, ...],
        glob_pattern: Optional[str] = None,
        min_file_age_s: Optional[float] = None,
    ):
        """
        Args:
            path_to_monitor (Path): The folder to list. It is resolved to an absolute path
                once, so later changes of the working directory do not affect it.
            accepted_extensions (Tuple[str, ...]): The extensions to keep, with or without
                the leading dot (e.g. `InjectorDispatcher.list_supported_ext()`). They are
                normalized to lower case with a leading dot, and file names are matched
                case-sensitively, so `drive.MCAP` is not listed.
            glob_pattern (Optional[str]): A glob pattern the files must also match. It is
                matched against the whole path relative to `path_to_monitor`, with `/` as
                separator: `*` matches any number of characters inside one folder, `?` one
                character inside one folder, and `**` exactly one folder. So
                `"run_*/*.mcap"` matches `run_01/x.mcap` but not `a/b/run_01/x.mcap`, and
                `"**/*.mcap"` does not match a file at the root of the folder.
                Default: None (all files).
            min_file_age_s (Optional[float]): Minimum time, in seconds, since the last
                modification of a file for it to be listed. `None` or `0` disables the
                check. Default: None

        Raises:
            ValueError: If `path_to_monitor` does not exist or is not a folder.
        """

        self._path_to_monitor = path_to_monitor.resolve()

        if not self._path_to_monitor.exists() or not self._path_to_monitor.is_dir():
            raise ValueError(
                f"Cannot instantiate {LocalFileSource.__name__} since passed path `{self._path_to_monitor}` is invalid (does not exist or is not a folder)"
            )

        self._accepted_extensions = tuple(
            e.lower() if e.startswith(".") else f".{e.lower()}"
            for e in accepted_extensions
        )
        self._glob_pattern = glob_pattern
        self._min_file_age_s = min_file_age_s

    def list_files(self) -> Iterable[FileRef]:
        """
        Lists the files of the monitored folder that pass the filters (see the class
        docstring).

        The listing is lazy: the folder is scanned while the result is iterated, and the
        result can be iterated only once, so call `list_files()` again for each scan. A file
        deleted during the scan is skipped. Hidden files are skipped and hidden folders are
        not entered (see the class docstring).

        Yields:
            FileRef: One per file, with `relative_path` relative to `path_to_monitor`.
        """

        glob_regex = (
            _compile_glob_pattern(self._glob_pattern) if self._glob_pattern else None
        )

        # `os.walk` gives the folders and the files of one folder at each step, and does not
        # enter the folders removed from `folder_names`: that is how a hidden folder is
        # skipped, with everything it holds.
        for folder_path, folder_names, file_names in os.walk(self._path_to_monitor):
            folder_names[:] = [
                name for name in folder_names if not name.startswith(".")
            ]

            for file_name in file_names:
                # Skip the hidden files, and the files without an accepted extension
                if file_name.startswith(".") or not file_name.endswith(
                    self._accepted_extensions
                ):
                    continue

                file_path = Path(folder_path, file_name)
                relative_path = file_path.relative_to(self._path_to_monitor)

                # Match the pattern against the whole path relative to the monitored folder
                if glob_regex is not None and not glob_regex.fullmatch(
                    relative_path.as_posix()
                ):
                    continue

                # Remove what is not a file, such as a symbolic link with no target
                if not file_path.is_file():
                    continue

                # The file may have been deleted after `os.walk` listed it: skip it rather
                # than aborting the whole scan.
                try:
                    file_stat = file_path.stat()
                except FileNotFoundError:
                    continue

                # Skip files modified less than `_min_file_age_s` seconds ago: they may
                # still be being written. Set the threshold to None to disable the check.
                if (
                    self._min_file_age_s
                    and time.time() - file_stat.st_mtime < self._min_file_age_s
                ):
                    continue

                file_uri = file_path.as_uri()
                file_size_bytes = file_stat.st_size
                mtime_ns = file_stat.st_mtime_ns

                file_ref = FileRef(
                    relative_path.as_posix(),
                    file_uri,
                    file_size_bytes,
                    mtime_ns,
                )

                yield file_ref

    def get_local_path(self, ref: FileRef) -> Path:
        """
        Returns the path of the file described by `ref`, inside the monitored folder.
        Nothing is copied: the path points to the file itself.

        Args:
            ref (FileRef): A `FileRef` returned by `list_files()`.

        Returns:
            Path: `path_to_monitor / ref.relative_path`.
        """
        return self._path_to_monitor / ref.relative_path


class ObjectStoreFileSource:
    """`FileSource` for an object store (e.g. S3). Not implemented yet."""

    pass
