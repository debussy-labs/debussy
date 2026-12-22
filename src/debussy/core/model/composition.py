"""The composition model: the contract of a composition and its base class.

A composition builds the workflow of one pipeline from its movements. ``play`` is the
public verb: it plays the composition as its ``pipeline:`` section asks, as one
workflow, or as one per movement when ``split_by_movement`` is true. ``multi_play``
always gives one workflow per movement. ``build`` and ``build_multi_dag`` do the work
and are what a subclass overrides. Each concrete composition has an ``auto_play()``
that calls ``play`` with its own movement builder, and ``build_workflow`` calls
``auto_play()``.
"""

from collections.abc import Callable, Sequence
from typing import Protocol

import inject

from debussy.core.config.composition import ConfigComposition, MovementParametersType
from debussy.core.contracts.workflow import PWorkflowDag, PWorkflowService
from debussy.core.model.movement import PMovement


class PComposition(Protocol):
    """What a composition offers: building the workflow of a pipeline.

    ``config`` is the composition's configuration and ``workflow_service`` the
    orchestrator's.
    """

    config: ConfigComposition
    workflow_service: PWorkflowService

    def play(self, *args, **kwargs) -> PWorkflowDag | Sequence[PWorkflowDag]:
        """Build the pipeline as its ``pipeline:`` section asks.

        ``build`` (one workflow), or ``multi_play`` (one per movement) when
        ``pipeline.split_by_movement`` is true.
        """
        pass

    def multi_play(self, *args, **kwargs) -> Sequence[PWorkflowDag]:
        """Build one workflow for each movement: the same as ``build_multi_dag``.

        The two names do the same. ``play`` calls it for a pipeline with
        ``split_by_movement: true``.
        """
        pass

    def build_multi_dag(
        self, movement_builder: Callable[[MovementParametersType], PMovement]
    ) -> Sequence[PWorkflowDag]:
        """Build one workflow for each entry of ``config.movements_parameters``.

        The alternative to ``build``, which builds a single workflow with all the
        movements.
        """
        pass

    def build(
        self, movement_builder: Callable[[MovementParametersType], PMovement]
    ) -> PWorkflowDag:
        """Build the workflow of the pipeline, with all its movements.

        One workflow for the whole pipeline. See ``build_multi_dag`` for one for each
        movement.
        """
        pass


class CompositionBase(PComposition):
    """Base class of every composition.

    It builds the workflow of ``config.pipeline`` from the movements that
    ``movement_builder`` makes for the entries of ``config.movements_parameters``.
    ``config`` and ``workflow_service`` are injected.
    """

    @inject.params(config=ConfigComposition, workflow_service=PWorkflowService)
    def __init__(
        self, *, config: ConfigComposition, workflow_service: PWorkflowService
    ):
        """Keep the injected ``config`` and ``workflow_service``."""
        self.config = config
        self.workflow_service = workflow_service

    def play(self, *args, **kwargs):
        """Play the composition as its ``pipeline:`` section asks.

        One workflow (``build``), or one per movement (``multi_play``) when
        ``pipeline.split_by_movement`` is true. ``play`` is the public name;
        ``build`` and ``build_multi_dag`` do the work and are what a subclass
        overrides.
        """
        if self.config.pipeline.split_by_movement:
            return self.multi_play(*args, **kwargs)
        return self.build(*args, **kwargs)

    def multi_play(self, *args, **kwargs):
        """Alias of ``build_multi_dag``.

        The two names do the same; ``build_multi_dag`` has the code.
        """
        return self.build_multi_dag(*args, **kwargs)

    def build_multi_dag(
        self, movement_builder: Callable[[MovementParametersType], PMovement]
    ) -> list[PWorkflowDag]:
        """Build one workflow for each entry of ``config.movements_parameters``.

        Each workflow has one movement and its id is ``<pipeline id>.<movement name>``,
        so a pipeline with three movements gives three workflows (three DAGs on
        Airflow). ``movement_builder`` makes the movement of each entry. Returns the
        workflows. ``build`` is the alternative that puts every movement in one
        workflow.
        """
        dags = []
        for movement_parameter in self.config.movements_parameters:
            pipeline = self.config.pipeline
            workflow_dag = self.workflow_service.workflow_dag(
                dag_id=pipeline.id + "." + movement_parameter.name, pipeline=pipeline
            )
            movement_builder(movement_parameter).play(workflow_dag=workflow_dag)
            dags.append(workflow_dag)
        return dags

    def build(
        self, movement_builder: Callable[[MovementParametersType], PMovement]
    ) -> PWorkflowDag:
        """Build the workflow of the pipeline, with all its movements.

        There is one workflow for the whole pipeline, with the pipeline's id, and every
        movement is built in it. ``movement_builder`` makes the movement of each entry
        of ``config.movements_parameters``. Returns the workflow. ``build_multi_dag`` is
        the alternative that makes one workflow for each movement.
        """
        pipeline = self.config.pipeline
        workflow_dag = self.workflow_service.workflow_dag(
            dag_id=pipeline.id, pipeline=pipeline
        )

        for movement_parameter in self.config.movements_parameters:
            movement = movement_builder(movement_parameter)
            movement.build(workflow_dag=workflow_dag)
        return workflow_dag
