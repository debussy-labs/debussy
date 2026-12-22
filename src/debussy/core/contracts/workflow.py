"""The workflow contract.

It is what an orchestrator implements to turn a pipeline into its own workflow (an
Airflow DAG, a local plan), and ``build_workflow``, which builds one pipeline with it.
"""

from collections.abc import Sequence
from typing import Protocol

import inject

from debussy.core.config.composition import ConfigComposition
from debussy.core.contracts.tasks.spec import TaskSpec


class PGroup(Protocol):
    pass


class PMovementGroup(PGroup):
    pass


class PPhraseGroup(PGroup):
    pass


class PMotifGroup(PGroup):
    pass


class PWorkflowDag(Protocol):
    pass


class PWorkflowService(Protocol):
    def motif_group(self, group_id, workflow_dag, phrase_group) -> PMotifGroup:
        pass

    def phrase_group(self, group_id, workflow_dag, movement_group) -> PPhraseGroup:
        pass

    def movement_group(self, group_id, workflow_dag) -> PMovementGroup:
        pass

    def workflow_dag(self, dag_id, pipeline=None, **kwargs) -> PWorkflowDag:
        """The workflow of one pipeline.

        ``pipeline`` is its ``ConfigPipeline``: each orchestrator turns the neutral keys and its own settings (``pipeline.options(<name>)``) into its arguments. ``kwargs`` are orchestrator arguments given directly.
        """

    def chain_tasks(self, *tasks):
        pass

    def build_tasks(
        self,
        group_id: str,
        specs: Sequence[TaskSpec],
        workflow_dag,
        phrase_group,
        grouped: bool = True,
    ):
        """Build a motif's orchestrator-neutral tasks, run in order.

        With ``grouped``, the tasks go in a motif group named ``group_id``,
        which is returned. Without it, there must be exactly one task, built
        directly in ``phrase_group`` and returned.
        """
        pass


def build_workflow(
    config: ConfigComposition,
    composition_cls: type,
    workflow_service: PWorkflowService,
):
    """Build one pipeline with ``workflow_service`` and return its workflow.

    The workflow is a DAG on Airflow. A pipeline with
    ``pipeline.split_by_movement: true`` returns a list, one workflow per
    movement. It rebinds the injected dependencies.
    """

    def inject_fn(binder: inject.Binder):
        binder.bind(PWorkflowService, workflow_service)
        binder.bind(ConfigComposition, config)

    inject.clear_and_configure(inject_fn, bind_in_runtime=False)
    return composition_cls().auto_play()
