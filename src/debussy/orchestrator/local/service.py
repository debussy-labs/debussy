"""``PWorkflowService`` for the local orchestrator: records a ``Plan``."""

from collections.abc import Sequence
from itertools import pairwise

from debussy.core.contracts.tasks import TaskSpec, validate_tasks
from debussy.core.contracts.workflow import PWorkflowService
from debussy.orchestrator.local.plan import Group, Plan, PlannedTask


class LocalWorkflowService(PWorkflowService):
    """Build a pipeline as a ``Plan`` of groups and ``TaskSpec``s.

    It uses the same task ids and edges as the Airflow orchestrator.
    """

    def workflow_dag(self, dag_id, pipeline=None, **kwargs) -> Plan:
        if pipeline is not None:
            kwargs = {**pipeline.neutral(), **pipeline.options("local"), **kwargs}
            kwargs.pop("id")
        return Plan(dag_id=dag_id, dag_kwargs=dict(kwargs))

    def movement_group(self, group_id, workflow_dag: Plan, description="") -> Group:
        return workflow_dag.add_group(group_id, "movement", None)

    def phrase_group(
        self, group_id, workflow_dag: Plan, movement_group: Group, description=""
    ) -> Group:
        return workflow_dag.add_group(group_id, "phrase", movement_group)

    def motif_group(
        self, group_id, workflow_dag: Plan, phrase_group: Group, description=""
    ) -> Group:
        return workflow_dag.add_group(group_id, "motif", phrase_group)

    def chain_tasks(self, *nodes):
        for upstream, downstream in pairwise(nodes):
            _plan_of(upstream).chain(upstream, downstream)

    def build_tasks(
        self,
        group_id: str,
        specs: Sequence[TaskSpec],
        workflow_dag: Plan,
        phrase_group: Group,
        grouped: bool = True,
    ):
        specs = validate_tasks(specs)
        if not specs:
            raise ValueError(f"Motif {group_id!r} has no tasks")
        if grouped:
            parent = self.motif_group(group_id, workflow_dag, phrase_group)
        elif len(specs) == 1:
            parent = phrase_group
        else:
            raise ValueError(
                f"Motif {group_id!r} has {len(specs)} tasks: only a motif with"
                " one task can build it outside a motif group"
            )
        tasks = [workflow_dag.add_task(spec, parent) for spec in specs]
        motif_tasks = {task.spec.name: task.id for task in tasks}
        for task in tasks:
            task.motif_tasks = motif_tasks
        for upstream, downstream in pairwise(tasks):
            workflow_dag.chain(upstream, downstream)
        return parent if grouped else tasks[0]


def _plan_of(node) -> Plan:
    if isinstance(node, Group):
        return node.plan
    if isinstance(node, PlannedTask):
        return node.group.plan
    raise TypeError(f"Cannot chain {type(node).__name__}: not a local group or task")
