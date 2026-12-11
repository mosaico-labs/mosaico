class ProfileError(Exception):
    """Base class for profile errors."""


class ProfileNotFoundError(ProfileError, KeyError):
    """
    Raised when no profile has the requested name.

    Raised by [`ProfileStore.get`][mosaicolabs.profiles.ProfileStore.get],
    [`ProfileStore.remove`][mosaicolabs.profiles.ProfileStore.remove] and
    [`ProfileStore.set_default`][mosaicolabs.profiles.ProfileStore.set_default]. Also a
    `KeyError`, whose message is shown as it is, without the quotes that `KeyError` adds.
    """

    def __str__(self) -> str:
        return str(self.args[0])  # KeyError would quote the message


class ProfileExistsError(ProfileError):
    """
    Raised when a profile is added under a name that is already in use.

    Raised by [`ProfileStore.add`][mosaicolabs.profiles.ProfileStore.add] unless
    `overwrite` is True.
    """

    pass


class ProfileConfigError(ProfileError):
    """The configuration file cannot be read or written."""
