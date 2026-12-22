"""Check that the local orchestrator can run a plan."""

from collections.abc import Iterable
from dataclasses import dataclass

from debussy.core.contracts.actions import warehouse
from debussy.core.contracts.tasks import ActionRegistry
from debussy.orchestrator.local.actions import LOCAL_CAPABILITIES, actions
from debussy.orchestrator.local.plan import Plan
from debussy.registry.providers import local
from debussy.routing import warehouse as warehouses


@dataclass(frozen=True)
class Problem:
    """Why the local orchestrator cannot run one task."""

    task_id: str
    message: str

    def __str__(self) -> str:
        return f"{self.task_id}: {self.message}"


def validate_plan(
    plan: Plan,
    registry: ActionRegistry | None = None,
    capabilities: Iterable = LOCAL_CAPABILITIES,
    task_ids: Iterable[str] | None = None,
) -> list[Problem]:
    """Every reason the plan cannot run locally, in task order.

    Empty when it can: each named action has a local implementation, the warehouse has a
    type for every column, and the orchestrator has every capability the tasks need.
    ``task_ids`` limits the check to the tasks a partial run selects.
    """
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
        if spec.is_named_action and spec.action in warehouse.ACTIONS:
            try:
                warehouses.check_columns(
                    warehouses.configured_warehouse() or local().LOCAL_WAREHOUSE,
                    spec.params,
                )
            except ValueError as error:
                problems.append(Problem(task.id, str(error)))
        missing = spec.required_capabilities - capabilities
        if missing:
            names = ", ".join(sorted(capability.value for capability in missing))
            problems.append(
                Problem(
                    task.id, f"needs capabilities the local orchestrator lacks: {names}"
                )
            )
    return problems
