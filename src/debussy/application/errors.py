"""Why a use case could not be done.

The message says what is wrong, not what to type: each interface has its own way to fix it.
The classes with a name of their own are for an interface to add that.
"""

from collections.abc import Callable

from debussy.registry import providers


class ApplicationError(Exception):
    """What the user asked cannot be done, or not as it was asked."""


class EnvironmentNotFound(ApplicationError):
    """No environment file was given, and there is none in the folders searched."""


class FileInTheWay(ApplicationError):
    """A file that would be written exists."""


class MovementNotChosen(ApplicationError):
    """The pipeline builds one workflow per movement, and this is for one of them."""


class DefinitionNotFound(ApplicationError):
    """A movement names a table definition file that does not exist."""


class ProjectNotFound(ApplicationError):
    """The current directory is not in a project."""


class FolderInTheWay(ApplicationError):
    """The folder of a new project has files."""


class RequestError(ApplicationError):
    """Something in a request is wrong, or missing.

    In ``text``, ``{field}`` stands for each of the ``fields`` of the request that it is
    about, which an interface shows by the name that the user gives it by.
    """

    def __init__(self, text: str, *fields: str) -> None:
        self._text = text
        self.fields = fields
        super().__init__(self.with_names(str))

    def with_names(self, name: Callable[[str], str]) -> str:
        """The message, with ``name(field)`` for each field."""
        text = self._text
        for field in self.fields:
            text = text.replace(f"{{{field}}}", name(field))
        return text


#: What a use case raises when something the user gave is wrong. Anything else is a bug.
USER_ERRORS = (ApplicationError, FileNotFoundError, ValueError, ImportError)


def error_message(error: BaseException) -> str:
    """What to tell the user about one of ``USER_ERRORS``."""
    return str(providers.missing_extra(error) or error)
