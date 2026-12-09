"""The orchestrator-neutral task contract.

A motif describes what to run as ``TaskSpec`` objects; an orchestrator decides how to
run them. Nothing here imports Airflow or any other orchestrator.
"""

from debussy.core.contracts.tasks.capabilities import (
    Capability,
    UnsupportedCapabilityError,
    check_capabilities,
)
from debussy.core.contracts.tasks.context import RunContext
from debussy.core.contracts.tasks.registry import ActionRegistry, UnknownActionError
from debussy.core.contracts.tasks.spec import (
    Action,
    PTaskMotif,
    TaskSpec,
    required_capabilities,
    result_of,
    validate_tasks,
)

__all__ = [
    "Action",
    "ActionRegistry",
    "Capability",
    "PTaskMotif",
    "RunContext",
    "TaskSpec",
    "UnknownActionError",
    "UnsupportedCapabilityError",
    "check_capabilities",
    "required_capabilities",
    "result_of",
    "validate_tasks",
]
