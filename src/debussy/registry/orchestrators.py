"""The orchestrators, and what each has for the providers."""

from importlib.metadata import EntryPoint
from types import ModuleType
from typing import Any

from debussy.registry import entry_points

#: The entry points of the orchestrators. The name is the one a pipeline's own settings
#: for the orchestrator go under (``pipeline.airflow:``).
GROUP = "debussy.orchestrators"

#: The entry points of the orchestrators that keep connections of their own. The name is
#: a variable set in the environment of each of their tasks; the module reads the
#: connections there (``debussy.connections.orchestrated``).
TASK_CONNECTIONS_GROUP = "debussy.task_connections"

#: The entry points of the Airflow side of each provider that has one: the provider
#: operators, hooks and connections. The docstring of ``debussy.orchestrator.airflow``
#: explains what such a module declares.
AIRFLOW_INTEGRATIONS_GROUP = "debussy.airflow_integrations"


def names() -> tuple[str, ...]:
    """The orchestrators, by name."""
    return tuple(entry_points.entries(GROUP))


def task_connections() -> dict[str, EntryPoint]:
    """The variable an orchestrator's tasks have -> the module with their connections."""
    return entry_points.entries(TASK_CONNECTIONS_GROUP)


def airflow_declarations(name: str) -> dict[str, tuple[Any, ModuleType]]:
    """The ``name`` declarations of the Airflow integrations: key -> (value, module)."""
    return entry_points.declarations(AIRFLOW_INTEGRATIONS_GROUP, name)


def airflow_declared(name: str) -> dict:
    """The ``name`` declarations of the Airflow integrations, merged."""
    return entry_points.declared(AIRFLOW_INTEGRATIONS_GROUP, name)
