from collections.abc import Sequence
from typing import Protocol

import inject

from debussy.core.config.composition import ConfigComposition, MovementParametersType
from debussy.core.contracts.workflow import PMovementGroup, PWorkflowService
from debussy.core.model.phrase import PPhrase


class PMovement(Protocol):
    name: str
    phrases: Sequence[PPhrase]
    workflow_service: PWorkflowService

    def play(self, *args, **kwargs):
        pass

    def build(self, dag) -> PMovementGroup:
        pass


class MovementBase(PMovement):
    @inject.params(config=ConfigComposition, workflow_service=PWorkflowService)
    def __init__(
        self,
        *,
        config: ConfigComposition,
        workflow_service: PWorkflowService,
        phrases: Sequence[PPhrase],
        name=None,
    ) -> None:
        self.name = name or self.__class__.__name__
        self.config = config
        self.phrases = phrases
        self.workflow_service = workflow_service

    def play(self, *args, **kwargs):
        return self.build(*args, **kwargs)

    def build(self, workflow_dag) -> PMovementGroup:
        movement_group = self.workflow_service.movement_group(
            group_id=self.name, workflow_dag=workflow_dag
        )
        current_task_group = self.phrases[0].build(workflow_dag, movement_group)

        for phrase in self.phrases[1:]:
            phrase_task_group = phrase.build(workflow_dag, movement_group)
            self.workflow_service.chain_tasks(current_task_group, phrase_task_group)
            current_task_group = phrase_task_group
        return movement_group


class PStartPhrase(PPhrase, Protocol):
    pass


class PIngestionSourceToRawVaultStoragePhrase(PPhrase, Protocol):
    def setup(self, destination_storage_uri):
        pass


class PRawVaultStorageToDataWarehouseRawPhrase(PPhrase, Protocol):
    def setup(
        self,
        movement_parameters: MovementParametersType,
        source_storage_uri_prefix,
        datawarehouse_raw_uri,
    ):
        pass


class PEndPhrase(PPhrase, Protocol):
    pass
