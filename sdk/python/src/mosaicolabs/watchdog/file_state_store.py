"""
Persistent record of what the Watchdog did with each file.

The `FileStateStore` keeps the state of every file the Watchdog has seen, keyed by its path
relative to the monitored folder (e.g. `run_01/drive.mcap`), in the status file
`.dataset_status.toml` inside `watched_dir`. A file with no state is new.
"""

import os
import tempfile
import threading
import tomllib
from enum import Enum
from pathlib import Path, PurePosixPath
from typing import Any, Dict, Optional, Set, Tuple

import tomli_w

from mosaicolabs.logging_config import get_logger

from .file_source import FileRef

# Set the hierarchical logger
logger = get_logger(__name__)


class FileState(Enum):
    """The state of a file known to the `FileStateStore`. A file with no state is new."""

    LOADED = 1
    """Injected successfully."""

    QUARANTINED = 2
    """Injection failed. Deleting its entry makes the Watchdog try the file again."""

    IN_QUEUE = 3
    """Queued or currently being loaded. Only the entries of the running Watchdog count: a
    file left `IN_QUEUE` by a previous run is new."""


class FolderStatus(Enum):
    """The `status` of a table of the status file, computed again at every scan."""

    COMPLETED = "COMPLETED"
    """Every file of the folder is loaded."""

    PARTIAL = "PARTIAL"
    """At least one file of the folder is quarantined."""

    WAITING = "WAITING"
    """No file is quarantined, but at least one is still in the queue."""

    INVALID = "INVALID"
    """Set by hand. The Watchdog never overwrites it."""


STATUS_FILE_NAME = ".dataset_status.toml"
"""Name of the status file, inside `watched_dir`."""

STATUS_KEY = "status"
"""Key of the status of a table. No file is named like this, since every file has an
extension."""

ROOT_TABLE = "."
"""Name of the table of the files directly inside `watched_dir`."""

OLD_STATE_FILE_NAMES = (".already_loaded.txt", ".quarantine_file.txt")
"""The state files used before the status file. They are no longer read."""


class StatusFileError(RuntimeError):
    """The status file cannot be read, or has an entry with an unknown state. The Watchdog
    stops, since it cannot tell which files are new."""


class FileStateStore:
    """
    Keeps the state of every file the Watchdog has seen: `loaded`, `quarantined` or
    `in_queue`. A file with no state is new.

    The states are kept in `.dataset_status.toml` inside `watched_dir`, with one table per
    folder holding files, named after its path relative to `watched_dir` (`"."` for
    `watched_dir` itself), and one entry per file:

    ```toml
    ["."]
    status = "COMPLETED"
    "drive.mcap" = "LOADED"

    [run_01]
    status = "PARTIAL"
    "a.mcap" = "LOADED"
    "b.db3" = "QUARANTINED"
    ```

    Every change reads the file again and writes it back whole, so manual edits are kept:
    deleting an entry makes the Watchdog try the file again. `refresh()` reads the file at
    every scan and computes `status` again, overwriting a manual edit except `INVALID`. An
    entry with an unknown state, or a file that is not valid TOML, raises
    `StatusFileError`.

    The public methods hold a lock, since the Producer and the Consumer threads use the store
    at the same time.
    """

    def __init__(self, watched_dir: Path):
        """
        Args:
            watched_dir (Path): The folder holding the status file. The Watchdog passes the
                monitored folder itself (`path_to_monitor`), so it must be writable.

        Raises:
            ValueError: If `watched_dir` does not exist or is not a folder.
            StatusFileError: If the status file exists but cannot be read, or has an entry
                with an unknown state.
        """
        self._watched_dir: Path = watched_dir.resolve()
        self.status_path = self._watched_dir.joinpath(STATUS_FILE_NAME)

        if not self._watched_dir.exists() or not self._watched_dir.is_dir():
            raise ValueError(
                f"Cannot instantiate {FileStateStore.__name__} since passed path `{self._watched_dir}` is invalid (does not exist or is not a folder)"
            )

        self._in_queue: Set[str] = set()
        """The files queued by this Watchdog, keyed by relative path."""

        self._file_cache: Dict[str, FileState] = {}
        """State of every known file, keyed by relative path, as of the last read of the
        status file, plus the `in_queue` entries of this Watchdog."""

        self._lock = threading.Lock()
        """Lock to avoid race conditions"""

        old_files = [
            name
            for name in OLD_STATE_FILE_NAMES
            if self._watched_dir.joinpath(name).exists()
        ]
        if old_files:
            logger.warning(
                f"{' and '.join(old_files)} are no longer read: the Watchdog records the files "
                f"in {STATUS_FILE_NAME}. The files listed there are tried again."
            )

        # An unreadable status file raises here, so the Watchdog refuses to start instead of
        # treating every file as new
        self._file_cache = self._states(self._read())

    @staticmethod
    def _split(r_path: str) -> Tuple[str, str]:
        """Returns the table and the key of the file at `r_path`, e.g. `("run_01", "a.mcap")`."""
        path = PurePosixPath(r_path)
        table = str(path.parent)
        return (table if table != "." else ROOT_TABLE), path.name

    def _read(self) -> Dict[str, Dict[str, Any]]:
        """
        Reads the status file. A missing file counts as empty.

        Raises:
            StatusFileError: If the file cannot be read, is not valid TOML, or holds a value
                that is not a table at the top level.
        """
        try:
            with open(self.status_path, "rb") as f:
                tables = tomllib.load(f)
        except FileNotFoundError:
            return {}
        except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as e:
            raise StatusFileError(f"Cannot read '{self.status_path}': {e}") from e

        for name, table in tables.items():
            if not isinstance(table, dict):
                raise StatusFileError(
                    f"Cannot read '{self.status_path}': `{name}` is not a table"
                )
        return tables

    def _states(self, tables: Dict[str, Dict[str, Any]]) -> Dict[str, FileState]:
        """
        Returns the state of every file of `tables`, plus the `in_queue` entries of this
        Watchdog. An `IN_QUEUE` entry of the file that this Watchdog did not queue is left
        out, so the file is new. A `LOADED` or `QUARANTINED` entry wins over `in_queue`.

        Raises:
            StatusFileError: If an entry has an unknown state.
        """
        states: Dict[str, FileState] = dict.fromkeys(self._in_queue, FileState.IN_QUEUE)
        for name, table in tables.items():
            for key, value in table.items():
                if key == STATUS_KEY:
                    continue
                r_path = key if name == ROOT_TABLE else f"{name}/{key}"
                try:
                    state = FileState[value] if isinstance(value, str) else None
                except KeyError:
                    state = None
                if state is None:
                    raise StatusFileError(
                        f"Unknown state {value!r} for '{r_path}' in '{self.status_path}'"
                    )
                if state is not FileState.IN_QUEUE:
                    states[r_path] = state
        return states

    def _write(self, tables: Dict[str, Dict[str, Any]], states: Dict[str, FileState]):
        """
        Writes `states` to the status file, with the `status` of every table computed again,
        if the content changed. An `INVALID` status, and a table without entries whose status
        is `INVALID`, are kept from `tables`. The file is replaced atomically.

        Raises:
            OSError: If the status file cannot be written.
        """
        entries: Dict[str, Dict[str, FileState]] = {}
        for r_path, state in states.items():
            table, key = self._split(r_path)
            entries.setdefault(table, {})[key] = state

        invalid = {
            name
            for name, table in tables.items()
            if table.get(STATUS_KEY) == FolderStatus.INVALID.value
        }

        out: Dict[str, Dict[str, str]] = {}
        for name in sorted(
            entries.keys() | invalid, key=lambda n: (n != ROOT_TABLE, n)
        ):
            files = entries.get(name, {})
            if name in invalid:
                status = FolderStatus.INVALID
            elif FileState.QUARANTINED in files.values():
                status = FolderStatus.PARTIAL
            elif FileState.IN_QUEUE in files.values():
                status = FolderStatus.WAITING
            else:
                status = FolderStatus.COMPLETED
            out[name] = {STATUS_KEY: status.value}
            out[name].update({key: files[key].name for key in sorted(files)})

        content = tomli_w.dumps(out)
        try:
            if self.status_path.read_text(encoding="utf-8") == content:
                return
        except (OSError, UnicodeDecodeError):
            pass

        fd, tmp = tempfile.mkstemp(dir=self._watched_dir, prefix=f"{STATUS_FILE_NAME}.")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(content)
            os.chmod(tmp, 0o644)
            os.replace(tmp, self.status_path)
        finally:
            if os.path.exists(tmp):
                os.remove(tmp)

    def _update(self, r_path: str, state: FileState):
        """
        Reads the status file, sets the state of `r_path`, and writes the file back. Must be
        called with the lock held.

        Raises:
            StatusFileError: If the status file cannot be read, or has an entry with an
                unknown state. Nothing is written.
            OSError: If the status file cannot be written.
        """
        tables = self._read()
        if state is FileState.IN_QUEUE:
            self._in_queue.add(r_path)
        else:
            self._in_queue.discard(r_path)
        states = self._states(tables)
        states[r_path] = state
        self._write(tables, states)
        self._file_cache = states

    # Public API

    def refresh(self):
        """
        Reads the status file again, keeping the `in_queue` entries, and writes it back with
        the `status` of every table computed again. The Watchdog calls it at the start of
        every scan, so manual edits take effect while it runs.

        Raises:
            StatusFileError: If the status file cannot be read, or has an entry with an
                unknown state.
            OSError: If the status file cannot be written.
        """

        with self._lock:
            tables = self._read()
            states = self._states(tables)
            self._write(tables, states)
            self._file_cache = states

    def mark_loaded(self, file_ref: FileRef):
        """
        Marks the file as `loaded`, replacing its `in_queue` state. The Consumer calls it
        after a successful injection.

        Args:
            file_ref (FileRef): The file loaded successfully.

        Raises:
            StatusFileError: If the status file cannot be read, or has an entry with an
                unknown state.
            OSError: If the status file cannot be written.
        """
        with self._lock:
            self._update(file_ref.relative_path, FileState.LOADED)

    def mark_quarantined(self, file_ref: FileRef):
        """
        Marks the file as `quarantined`, replacing its `in_queue` state. The Consumer calls
        it when the injection failed (see `on_error`).

        Args:
            file_ref (FileRef): The file whose injection failed.

        Raises:
            StatusFileError: If the status file cannot be read, or has an entry with an
                unknown state.
            OSError: If the status file cannot be written.
        """
        with self._lock:
            self._update(file_ref.relative_path, FileState.QUARANTINED)

    def mark_in_queue(self, file_ref: FileRef):
        """
        Marks the file as `in_queue`. The Producer calls it before appending the file to the
        queue, so later scans do not queue it again until its outcome is recorded with
        `mark_loaded()` or `mark_quarantined()`.

        Args:
            file_ref (FileRef): The file about to be queued.

        Raises:
            StatusFileError: If the status file cannot be read, or has an entry with an
                unknown state.
            OSError: If the status file cannot be written.
        """
        with self._lock:
            self._update(file_ref.relative_path, FileState.IN_QUEUE)

    def get_state(self, file_ref: FileRef) -> Optional[FileState]:
        """
        Returns the state of a file.

        Args:
            file_ref (FileRef): The file you want to know the state of.

        Returns:
            Optional[FileState]: The state of the file, or `None` if the file is new.
        """
        with self._lock:
            return self._file_cache.get(file_ref.relative_path)
