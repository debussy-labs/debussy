from collections.abc import Callable, Sequence
from typing import Protocol

import inject

from debussy.core.config.composition import ConfigComposition, MovementParametersType
from debussy.core.contracts.workflow import PWorkflowDag, PWorkflowService
from debussy.core.model.movement import PMovement


class PComposition(Protocol):
    config: ConfigComposition
    workflow_service: PWorkflowService

    def play(self, *args, **kwargs) -> PWorkflowDag:
        pass

    def multi_play(self, *args, **kwargs) -> Sequence[PWorkflowDag]:
        pass

    def build_multi_dag(
        self, movement_builder: Callable[[MovementParametersType], PMovement]
    ) -> Sequence[PWorkflowDag]:
        pass

    def build(
        self, movement_builder: Callable[[MovementParametersType], PMovement]
    ) -> PWorkflowDag:
        pass


class CompositionBase(PComposition):
    @inject.params(config=ConfigComposition, workflow_service=PWorkflowService)
    def __init__(
        self, *, config: ConfigComposition, workflow_service: PWorkflowService
    ):
        self.config = config
        self.workflow_service = workflow_service

    def play(self, *args, **kwargs):
        return self.build(*args, **kwargs)

    def multi_play(self, *args, **kwargs):
        return self.build_multi_dag(*args, **kwargs)

    def build_multi_dag(
        self, movement_builder: Callable[[MovementParametersType], PMovement]
    ) -> list[PWorkflowDag]:
        dags = list()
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
        pipeline = self.config.pipeline
        workflow_dag = self.workflow_service.workflow_dag(
            dag_id=pipeline.id, pipeline=pipeline
        )

        for movement_parameter in self.config.movements_parameters:
            movement = movement_builder(movement_parameter)
            movement.build(workflow_dag=workflow_dag)
        return workflow_dag
