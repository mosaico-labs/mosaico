import os
import sys
import tempfile
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import tomli_w

from .errors import ProfileConfigError, ProfileExistsError, ProfileNotFoundError

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib

DEFAULT_PORT = 6726
CONFIG_PATH_ENV = "MOSAICO_CONFIG_PATH"
DEFAULT_CONFIG_PATH = Path.home() / ".mosaico" / "config.toml"


def split_host_port(host: str) -> tuple[str, int | None]:
    """
    Strips `http(s)://` and the trailing `/` from `host` and splits off an
    embedded port, as in `"localhost:1234"`.

    Args:
        host (str): The host, optionally with scheme and port.

    Returns:
        tuple[str, int | None]: The bare host and the embedded port, or `None` if
            there is none.

    Raises:
        ValueError: If the embedded port is not a number.
    """
    h = host.strip().rstrip("/").replace("http://", "").replace("https://", "")
    if ":" in h:
        host_part, port_str = h.rsplit(":", 1)
        if not port_str.isdigit():
            raise ValueError(f"Malformed input host '{h}'")
        return host_part, int(port_str)
    return h, None


def normalize_host_port(host: str, port: int | None = None) -> tuple[str, int]:
    """
    Splits `host` like `split_host_port`, taking the port from `port` when it
    is not embedded in `host`.

    Args:
        host (str): The host, optionally with scheme and port.
        port (int | None): The port, if not embedded in `host`.

    Returns:
        tuple[str, int]: The bare host and the port, `DEFAULT_PORT` if none is given.

    Raises:
        ValueError: If the port is given twice or the embedded port is not a number.
    """
    h, embedded_port = split_host_port(host)
    if embedded_port is not None and port is not None:
        raise ValueError(f"Port given twice: embedded={embedded_port}, argument={port}")
    if embedded_port is not None:
        port = embedded_port
    return h, DEFAULT_PORT if port is None else port


@dataclass(frozen=True)
class Profile:
    """
    A named connection profile. `host` is required and normalized on creation:
    `"https://example.com:1234/"` becomes host `"example.com"` and port `1234`.
    """

    name: str
    host: str
    port: int | None = None
    api_key: str = field(default="", repr=False)
    tls: bool = False
    cert_path: str = ""
    default: bool = False

    def __post_init__(self) -> None:
        host, port = normalize_host_port(self.host, self.port)
        if not host:
            raise ValueError("host must not be empty")
        object.__setattr__(self, "host", host)
        object.__setattr__(self, "port", port)
        object.__setattr__(self, "api_key", self.api_key.strip())
        object.__setattr__(self, "cert_path", self.cert_path.strip())

    @classmethod
    def _from_table(cls, name: str, table: dict[str, Any]) -> "Profile":
        try:
            return cls(
                name=name,
                host=str(table.get("host", "")),
                port=int(table.get("port", DEFAULT_PORT)),
                api_key=str(table.get("api_key", "")),
                tls=bool(table.get("tls", False)),
                cert_path=str(table.get("cert_path", "")),
                default=bool(table.get("default", False)),
            )
        except (TypeError, ValueError) as e:
            raise ProfileConfigError(f"Invalid profile '{name}': {e}") from e


class ProfileStore:
    """
    The profiles in a Mosaico configuration file, found by default in
    `$MOSAICO_CONFIG_PATH` or `~/.mosaico/config.toml`.

    Concurrent writers are not locked against each other. At most one
    profile is the default: a profile added when there is no default becomes
    the default, and removing the default promotes the first remaining profile.

    Every method raises `ProfileConfigError` if the file cannot be read or
    written, or if it has more than one default profile.
    """

    def __init__(self, path: str | os.PathLike[str] | None = None):
        """
        Args:
            path (str | os.PathLike[str] | None): The configuration file. Defaults
                to `$MOSAICO_CONFIG_PATH`, then `~/.mosaico/config.toml`.
        """
        self.path = Path(path or os.getenv(CONFIG_PATH_ENV) or DEFAULT_CONFIG_PATH)

    def list(self) -> list[Profile]:
        """
        Lists the profiles in the file.

        Returns:
            list[Profile]: All profiles, in file order.
        """
        return [
            Profile._from_table(name, table) for name, table in self._load().items()
        ]

    def get(self, name: str) -> Profile:
        """
        Gets a profile by name.

        Args:
            name (str): The profile to get.

        Returns:
            Profile: The profile called `name`.

        Raises:
            ProfileNotFoundError: If no profile has this name.
        """
        return Profile._from_table(name, self._require(self._load(), name))

    def get_default(self) -> Profile | None:
        """
        Gets the default profile.

        Returns:
            Profile | None: The default profile, or `None` if no profile is the default.
        """
        return next((p for p in self.list() if p.default), None)

    def add(self, profile: Profile, *, overwrite: bool = False) -> Profile:
        """
        Saves `profile` in the file.

        The profile becomes the default when `profile.default` is True, when no
        profile is the default yet, or when it overwrites the current default,
        so the file is never left without a default. The other profiles then
        lose the flag.

        Args:
            profile (Profile): The profile to save.
            overwrite (bool): What to do when a profile with the same name exists:
                False raises `ProfileExistsError`, True replaces it.

        Returns:
            Profile: The saved profile, with its final `default` flag.

        Raises:
            ProfileExistsError: If the profile exists and `overwrite` is False.
        """
        data = self._load()
        existing = data.get(profile.name)
        if existing is not None and not overwrite:
            raise ProfileExistsError(f"Profile '{profile.name}' already exists")
        replaces_default = existing is not None and existing.get("default", False)
        has_default = any(table.get("default") for table in data.values())
        is_default = profile.default or replaces_default or not has_default
        if is_default:
            for table in data.values():
                table["default"] = False
        saved = replace(profile, default=is_default)
        data[profile.name] = {
            "host": saved.host,
            "port": saved.port,
            "api_key": saved.api_key,
            "tls": saved.tls,
            "cert_path": saved.cert_path,
            "default": saved.default,
        }
        self._save(data)
        return saved

    def remove(self, name: str) -> Profile | None:
        """
        Removes a profile. If it was the default, the first remaining profile
        becomes the default.

        Args:
            name (str): The profile to remove.

        Returns:
            Profile | None: The profile promoted to default, or `None` if the
                default did not change.

        Raises:
            ProfileNotFoundError: If no profile has this name.
        """
        data = self._load()
        was_default = self._require(data, name).get("default", False)
        del data[name]
        promoted = None
        if was_default and data:
            first = next(iter(data))
            data[first]["default"] = True
            promoted = Profile._from_table(first, data[first])
        self._save(data)
        return promoted

    def set_default(self, name: str) -> Profile:
        """
        Makes a profile the default one.

        Args:
            name (str): The profile to make the default.

        Returns:
            Profile: The new default profile.

        Raises:
            ProfileNotFoundError: If no profile has this name.
        """
        data = self._load()
        self._require(data, name)
        for profile_name, table in data.items():
            table["default"] = profile_name == name
        self._save(data)
        return Profile._from_table(name, data[name])

    @staticmethod
    def _require(data: dict[str, dict[str, Any]], name: str) -> dict[str, Any]:
        """
        Gets the table of a profile from the parsed file.

        Args:
            data (dict[str, dict[str, Any]]): The profile tables, keyed by name.
            name (str): The profile to get.

        Returns:
            dict[str, Any]: The table of profile `name`.

        Raises:
            ProfileNotFoundError: If no profile has this name.
        """
        if name not in data:
            raise ProfileNotFoundError(f"Profile '{name}' does not exist")
        return data[name]

    def _load(self) -> dict[str, dict[str, Any]]:
        """
        Reads the file. A missing file means no profiles.

        Returns:
            dict[str, dict[str, Any]]: The profile tables, keyed by name.

        Raises:
            ProfileConfigError: If the file cannot be read or parsed, has
                entries that are not tables, or has more than one default.
        """
        try:
            with open(self.path, "rb") as f:
                data = tomllib.load(f)
        except FileNotFoundError:
            return {}
        except (OSError, tomllib.TOMLDecodeError) as e:
            raise ProfileConfigError(f"Cannot read {self.path}: {e}") from e
        if not all(isinstance(table, dict) for table in data.values()):
            raise ProfileConfigError(f"{self.path}: only profile tables are allowed")
        defaults = [name for name, table in data.items() if table.get("default")]
        if len(defaults) > 1:
            raise ProfileConfigError(
                f"{self.path}: more than one default profile ({', '.join(defaults)})"
            )
        return data

    def _save(self, data: dict[str, dict[str, Any]]) -> None:
        """
        Writes the file atomically: writes a temporary file (mode 0600) next
        to the real file, then renames it over the original. If the configured
        path is a symlink, the file it points to is replaced and the symlink
        is kept.

        Args:
            data (dict[str, dict[str, Any]]): The profile tables, keyed by name.

        Raises:
            ProfileConfigError: If the file cannot be written. The original
                file is left unchanged.
        """
        content = tomli_w.dumps(data)
        path = self.path.resolve()
        tmp = None
        try:
            path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=path.parent)  # mode 0600
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(content)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
        except OSError as e:
            if tmp and os.path.exists(tmp):
                os.unlink(tmp)
            raise ProfileConfigError(f"Cannot write {self.path}: {e}") from e
