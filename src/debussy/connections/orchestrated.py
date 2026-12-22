"""Connections kept by the orchestrator that runs the task.

An orchestrator with connections of its own names, in the entry points
``debussy.task_connections`` (``debussy.registry.orchestrators``), a variable its tasks
have and the module that reads them. A provider asks here first, and uses its own settings (``DEBUSSY__<PROVIDER>__<ID>``)
when there is no answer, so it does not know which orchestrator runs it.

The variable is checked at each call and the module is loaded by name: it works in any
function a task runs, with nothing to set up before.
"""

import os
from collections.abc import Callable
from typing import Any

from debussy.registry import entry_points
from debussy.registry.orchestrators import task_connections

#: The kind of a connection read as plain settings, a dict with the keys of
#: ``debussy.connections``. The other kinds are the platform types (``gcp``...), each
#: with the object its provider expects.
SETTINGS = "settings"


def connection_reader(kind: str) -> Callable[[str], Any] | None:
    """The function that reads a ``kind`` connection of the running task by its id.

    ``None`` outside a task, and when the orchestrator has no connection of that kind.
    """
    for variable, entry in task_connections().items():
        if os.environ.get(variable):
            return entry_points.load(entry).connection_reader(kind)
    return None
