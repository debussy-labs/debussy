"""The CLI's errors and exit codes."""

EXIT_OK, EXIT_FAILED, EXIT_USAGE = 0, 1, 2


class CliError(Exception):
    """An error the CLI reports in one line, with exit code 2."""
