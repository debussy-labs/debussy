"""The connections of the user: see them, save them on the machine, and try them."""

import json
import os
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

from debussy.application.browser import open_settings
from debussy.application.errors import ApplicationError
from debussy.connections import VARIABLE_PREFIX, saved, saved_name, variable_name
from debussy.routing import rdbms

#: What an interface asks of a connection, besides its name and its type.
SETTINGS = ("host", "port", "user", "password", "database", "path")


@dataclass(frozen=True)
class KnownConnection:
    """A connection that a run on this machine finds."""

    name: str
    #: Only the settings that are harmless to show.
    settings: dict
    #: The environment variable that has it, which wins over the saved one.
    variable: str = ""
    is_saved: bool = False

    @property
    def address(self) -> str:
        """Where it goes: a file, or a server and its database."""
        found = self.settings
        if found.get("path"):
            return str(found["path"])
        user = f"{found['user']}@" if found.get("user") else ""
        port = f":{found['port']}" if found.get("port") else ""
        database = f"/{found['database']}" if found.get("database") else ""
        return f"{user}{found.get('host', '')}{port}{database}"


def connection_names(variables: Iterable[str]) -> list[str]:
    """The names of the connections in ``variables`` and of the saved ones."""
    found = {
        name.upper().removeprefix(VARIABLE_PREFIX).lower()
        for name in variables
        if name.upper().startswith(VARIABLE_PREFIX)
    }
    return sorted(found | saved.saved().keys())


def _shown(variable: str) -> dict:
    try:
        found = json.loads(os.environ[variable])
    except ValueError:
        return {}
    return saved.harmless(found) if isinstance(found, dict) else {}


def known_connections() -> list[KnownConnection]:
    """Each connection that a run on this machine finds by its name."""
    kept = saved.saved()
    found = []
    for name in connection_names(os.environ):
        variable = variable_name(name)
        if variable in os.environ:
            found.append(
                KnownConnection(name, _shown(variable), variable, name in kept)
            )
        else:
            found.append(KnownConnection(name, kept[name], is_saved=True))
    return found


def read_settings(given: Mapping[str, str], others: str = "") -> dict:
    """The settings of a form. ``others`` are more of them, as a JSON object."""
    try:
        more = json.loads(others or "{}")
    except ValueError:
        more = None
    if not isinstance(more, dict):
        raise ApplicationError(
            'The other settings are a JSON object, such as {"driver": "jdbc"}'
        )
    found: dict = {key: value for key, value in given.items() if value}
    if "port" in found:
        if not str(found["port"]).isdigit():
            raise ApplicationError("The port is a number")
        found["port"] = int(found["port"])
    return {**found, **more}


def _checked_name(name: str) -> str:
    if not name.strip():
        raise ApplicationError("Fill in the name of the connection")
    return saved_name(name.strip())


def with_saved_secrets(name: str, settings: dict) -> dict:
    """``settings``, with what the vault has of ``name`` and they do not.

    An interface does not show what is in the vault, so the user may leave it out.
    """
    key = saved_name(name.strip())
    kept = saved.saved().get(key)
    if kept is None or kept.get("type") != settings.get("type"):
        return settings
    return {**saved.secrets(key), **settings}


def save_connection(name: str, settings: dict) -> None:
    """Save a connection on this machine, for every project and interface.

    The path of a file becomes absolute, since a run may start in another folder.
    """
    key = _checked_name(name)
    entry = rdbms.find(str(settings.get("type", "")))
    if getattr(entry, "IS_FILE", False) and settings.get("path"):
        path = Path(settings["path"]).expanduser().absolute()
        settings = {**settings, "path": str(path)}
    try:
        saved.save(key, settings)
    except saved.VaultError as error:
        raise ApplicationError(
            f"The connection was not saved. {error}. You can set the variable "
            f"{variable_name(name.strip())} instead"
        ) from error


def remove_connection(name: str) -> None:
    """Remove a saved connection. One of an environment variable is not ours."""
    key = _checked_name(name)
    if key not in saved.saved():
        raise ApplicationError(f"No connection {key} is saved on this machine")
    saved.remove(key)


def try_connection(name: str, settings: dict) -> int:
    """Connect to the database of ``settings``, and count its tables."""
    with open_settings(name, settings) as source:
        return len(source.tables())
