"""The CLI's errors, warnings and exit codes."""

import sys

from debussy.application import errors
from debussy.application.new.dialog import ConnectionNotSet, UnsetConnection
from debussy.core.local import ENVIRONMENT_FILE_VARIABLE, WINDOWS

EXIT_OK, EXIT_FAILED, EXIT_USAGE = 0, 1, 2

#: What to type about an error, after its message.
_HINTS = {
    errors.EnvironmentNotFound: f"; pass --env or set {ENVIRONMENT_FILE_VARIABLE}",
    errors.FileInTheWay: ": pass --force to overwrite it",
    errors.MovementNotChosen: "; pick one with --movement",
    errors.DefinitionNotFound: " (debussy schema generate writes it)",
    errors.ProjectNotFound: ". debussy new project creates one",
    errors.FolderInTheWay: ": pass --force to write in it",
}
#: The fields of a request whose option has another name.
_OPTIONS = {
    "folder": "the folder: debussy new project <folder>",
    "movements": "--movement",
}


class CliError(errors.ApplicationError):
    """An error in the options or the answers."""


def option(field: str) -> str:
    """What to type to give the ``field`` of a request."""
    return _OPTIONS.get(field) or f"--{field.replace('_', '-')}"


def set_command(unset: UnsetConnection) -> str:
    """The command that sets a connection, in PowerShell on Windows."""
    if WINDOWS:
        return f"  $env:{unset.variable} = '{unset.example}'"
    return f"  export {unset.variable}='{unset.example}'"


def message(error: BaseException) -> str:
    """The line the CLI prints about ``error``."""
    if isinstance(error, errors.RequestError):
        return error.with_names(option)
    if isinstance(error, ConnectionNotSet):
        return f"{error}. Set it, then run this again:\n{set_command(error.unset)}"
    return errors.error_message(error) + _HINTS.get(type(error), "")


def warn(text: str) -> None:
    """Print a warning."""
    print(f"debussy: warning: {text}", file=sys.stderr)
