"""The CLI's errors and exit codes."""

from debussy.application import errors
from debussy.core.local import ENVIRONMENT_FILE_VARIABLE

EXIT_OK, EXIT_FAILED, EXIT_USAGE = 0, 1, 2

#: What to type about an error, after its message.
_HINTS = {
    errors.EnvironmentNotFound: f"; pass --env or set {ENVIRONMENT_FILE_VARIABLE}",
    errors.FileInTheWay: ": pass --force to overwrite it",
    errors.MovementNotChosen: "; pick one with --movement",
    errors.DefinitionNotFound: " (debussy schema generate writes it)",
}


class CliError(errors.ApplicationError):
    """An error in the options or the answers."""


def message(error: BaseException) -> str:
    """The line the CLI prints about ``error``."""
    return errors.error_message(error) + _HINTS.get(type(error), "")
