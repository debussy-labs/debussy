"""What a use case may ask and tell the user while it works."""

import os
from dataclasses import dataclass
from typing import Protocol

from debussy.application.errors import ApplicationError
from debussy.connections import is_secret_uri, saved, saved_name, variable_name


@dataclass(frozen=True)
class UnsetConnection:
    """A connection that needs an environment variable, which is not set."""

    connection: str
    variable: str
    #: A value for the variable, with what the user has to fill in.
    example: str


class ConnectionNotSet(ApplicationError):
    """The use case reads from a connection that is not set."""

    def __init__(self, unset: UnsetConnection) -> None:
        super().__init__(f"The connection {unset.connection} is not set")
        self.unset = unset


def unset_connection(connection: str, example: str) -> UnsetConnection | None:
    """What is missing of ``connection``, or ``None`` when it can be read."""
    if is_secret_uri(connection):
        return None
    variable = variable_name(connection)
    if variable in os.environ or saved_name(connection) in saved.saved():
        return None
    return UnsetConnection(connection, variable, example)


class Dialog(Protocol):
    """How an interface answers for the user, and shows what they should know."""

    @property
    def no_input(self) -> bool:
        """Whether nothing is asked: every answer is its default."""
        ...

    def answer(self, text: str, default: str, choices: tuple[str, ...] = ()) -> str:
        """The answer to ``text``, or ``default``. ``choices`` are only suggested."""
        ...

    def choose(
        self, text: str, default: str, choices: tuple[str, ...], shown: bool = True
    ) -> str:
        """One of ``choices``. They are not listed when they are not ``shown``."""
        ...

    def several(self, text: str, names: list[str]) -> list[str]:
        """The ones of ``names`` that the user wants: by default, all."""
        ...

    def require(self, text: str, *fields: str) -> str:
        """An answer with no default. One of ``fields`` of the request gives it too."""
        ...

    def tell(self, text: str) -> None:
        """Something to know about what was written, or is asked next."""
        ...

    def warn(self, text: str) -> None:
        """Something that may be wrong."""
        ...

    def connection_not_set(self, unset: UnsetConnection) -> None:
        """What to set before the pipeline runs."""
        ...
