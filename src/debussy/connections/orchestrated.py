"""Connections kept by the orchestrator that runs the task.

An orchestrator with connections of its own names, in ``TASK_CONNECTIONS``
(``debussy.registry.orchestrators``), a variable its tasks have and the module that reads
them. A provider asks here first, and uses its own settings (``DEBUSSY__<PROVIDER>__<ID>``)
when there is no answer, so it does not know which orchestrator runs it.

The variable is checked at each call and the module is loaded by name: it works in any
function a task runs, with nothing to set up before.
"""

import os
from collections.abc import Callable
from importlib import import_module
from typing import Any

from debussy.registry.orchestrators import TASK_CONNECTIONS

#: The kind of a connection read as plain settings, a dict with the keys of
#: ``debussy.connections``. The other kinds are the platform types (``gcp``...), each
#: with the object its provider expects.
SETTINGS = "settings"


def connection_reader(kind: str) -> Callable[[str], Any] | None:
    """The function that reads a ``kind`` connection of the running task by its id.

    ``None`` outside a task, and when the orchestrator has no connection of that kind.
    """
    for variable, module in TASK_CONNECTIONS.items():
        if os.environ.get(variable):
            return import_module(module).connection_reader(kind)
    return None
