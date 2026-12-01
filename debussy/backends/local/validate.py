"""Check that the local backend can run a plan."""

from dataclasses import dataclass
from typing import Iterable, List, Optional

from debussy.backends.local.actions import LOCAL_CAPABILITIES, actions
from debussy.backends.local.plan import Plan
from debussy.core.tasks import ActionRegistry


@dataclass(frozen=True)
class Problem:
    """Why the local backend cannot run one task."""

    task_id: str
    message: str

    def __str__(self) -> str:
        return f"{self.task_id}: {self.message}"


def validate_plan(
    plan: Plan,
    registry: Optional[ActionRegistry] = None,
    capabilities: Iterable = LOCAL_CAPABILITIES,
    task_ids: Optional[Iterable[str]] = None,
) -> List[Problem]:
    """Every reason the plan cannot run locally, in task order. Empty when it
    can: each named action has a local implementation, and the backend has
    every capability the tasks need. ``task_ids`` limits the check to the
    tasks a partial run selects."""
    registry = actions if registry is None else registry
    capabilities = frozenset(capabilities)
    problems = []
    try:
        tasks = plan.topological_order()
    except ValueError as error:
        return [Problem(plan.dag_id, str(error))]
    if task_ids is not None:
        selected = set(task_ids)
        tasks = [task for task in tasks if task.id in selected]
    for task in tasks:
        spec = task.spec
        if spec.is_named_action and spec.action not in registry:
            problems.append(
                Problem(task.id, f"no local implementation of action {spec.action!r}")
            )
        missing = spec.required_capabilities - capabilities
        if missing:
            names = ", ".join(sorted(capability.value for capability in missing))
            problems.append(
                Problem(task.id, f"needs capabilities the local backend lacks: {names}")
            )
    return problems
