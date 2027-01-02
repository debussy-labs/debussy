"""The connections of the app: the saved ones, and what it keeps in memory (ADR-0058)."""

import json
import os
from collections.abc import Mapping

from debussy.application import connections
from debussy.application.errors import ApplicationError
from debussy.connections import saved, saved_name, variable_name


class Connections:
    """What the user set in the window, over the variables and the saved connections."""

    def __init__(self) -> None:
        #: Variable -> its value, for the processes of the app.
        self.variables: dict[str, str] = {}

    def names(self) -> list[str]:
        """The names of the connections, as the forms take them."""
        return connections.connection_names({*os.environ, *self.variables})

    def is_saved(self, name: str) -> bool:
        """Whether the machine keeps the connection."""
        return saved_name(name.strip()) in saved.saved()

    def in_memory(self, name: str) -> bool:
        """Whether the connection was set in the window, until the app closes."""
        return variable_name(name.strip()) in self.variables

    def settings(self, name: str) -> dict:
        """The settings to show of a connection, without what is in the vault."""
        if self.in_memory(name):
            return json.loads(self.variables[variable_name(name.strip())])
        return saved.saved().get(saved_name(name.strip()), {})

    def forget(self, name: str) -> None:
        """Forget a connection that was set in the window."""
        self.variables.pop(variable_name(name.strip()), None)

    def remove(self, name: str) -> None:
        """Forget a connection, and remove it from the machine."""
        if self.is_saved(name):
            connections.remove_connection(name)
        self.forget(name)

    def complete(self, name: str, settings: dict) -> dict:
        """``settings``, with what the vault has of the connection and they do not."""
        if self.in_memory(name) or not self.is_saved(name):
            return settings
        return connections.with_saved_secrets(name, settings)

    def set(
        self, name: str, given: Mapping[str, str], others: str = "", keep: bool = False
    ) -> None:
        """Set a connection until the app closes or, to ``keep`` it, on the machine."""
        if not name.strip():
            raise ApplicationError("Fill in the name of the connection")
        settings = self.complete(name, connections.read_settings(given, others))
        if keep:
            connections.save_connection(name, settings)
            self.forget(name)  # it would win over the saved one
        else:
            self.variables[variable_name(name.strip())] = json.dumps(settings)
