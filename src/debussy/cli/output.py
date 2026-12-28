"""The JSON output of the commands that check something.

A check prints one JSON object on the standard output, whose ``ok`` says what the exit code
says: ``true`` with 0, ``false`` with 1. A command that could not run (exit code 2) prints
no JSON: its error is on the standard error, as without ``--json``.
"""

import argparse
import json
from typing import TextIO


def add_json_argument(parser: argparse.ArgumentParser) -> None:
    """The ``--json`` option of a command that checks something."""
    parser.add_argument(
        "--json",
        action="store_true",
        help="print the result as JSON, for scripts and CI",
    )


def print_json(data: dict | list, out: TextIO) -> None:
    """Print ``data`` as JSON, indented."""
    print(json.dumps(data, indent=2), file=out)
