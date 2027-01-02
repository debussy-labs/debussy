"""The connections of a session of the app: in memory only, never in a file (ADR-0016)."""

import json
import os
from collections.abc import Mapping

from debussy.application.errors import ApplicationError
from debussy.connections import VARIABLE_PREFIX, variable_name

#: What the window asks of a connection, besides its name and its type.
SETTINGS = ("host", "port", "user", "password", "database", "path")


class Connections:
    """What the user set in the window, over the variables of the system."""

    def __init__(self) -> None:
        #: Variable -> its value, for the processes of the app.
        self.variables: dict[str, str] = {}

    def names(self) -> list[str]:
        """The names of the connections, as the forms take them."""
        found = {*os.environ, *self.variables}
        return sorted(
            name.removeprefix(VARIABLE_PREFIX).lower()
            for name in found
            if name.upper().startswith(VARIABLE_PREFIX)
        )

    def settings(self, name: str) -> dict:
        """The settings of a connection that was set in the window."""
        return json.loads(self.variables.get(variable_name(name), "{}"))

    def forget(self, name: str) -> None:
        """Forget a connection that was set in the window."""
        self.variables.pop(variable_name(name), None)

    def set(self, name: str, settings: Mapping[str, str], others: str = "") -> None:
        """Keep a connection. ``others`` are more settings, as a JSON object."""
        if not name.strip():
            raise ApplicationError("Fill in the name of the connection")
        try:
            more = json.loads(others or "{}")
        except ValueError:
            more = None
        if not isinstance(more, dict):
            raise ApplicationError(
                'The other settings are a JSON object, such as {"driver": "jdbc"}'
            )
        found: dict = {key: value for key, value in settings.items() if value}
        if "port" in found:
            if not str(found["port"]).isdigit():
                raise ApplicationError("The port is a number")
            found["port"] = int(found["port"])
        self.variables[variable_name(name.strip())] = json.dumps({**found, **more})
