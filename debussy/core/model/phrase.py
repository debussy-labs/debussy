from collections.abc import Sequence
from typing import Protocol

import inject

from debussy.core.config.composition import ConfigComposition
from debussy.core.contracts.workflow import PPhraseGroup, PWorkflowService
from debussy.core.model.motif import PMotif


class PPhrase(Protocol):
    motifs: Sequence[PMotif]

    def build(self, dag, parent_task_group) -> PPhraseGroup:
        pass


class PhraseBase(PPhrase):
    @inject.params(config=ConfigComposition, workflow_service=PWorkflowService)
    def __init__(
        self,
        *,
        config: ConfigComposition,
        workflow_service: PWorkflowService,
        motifs: Sequence[PMotif] = None,
        name=None,
    ) -> None:
        self.name = name or self.__class__.__name__
        self.config = config
        self.motifs = motifs or list()
        self.workflow_service = workflow_service

    def add_motif(self, motif):
        self.motifs.append(motif)

    def play(self, *args, **kwargs):
        return self.build(*args, **kwargs)

    def build(self, workflow_dag, movement_group):
        phrase_group = self.workflow_service.phrase_group(
            group_id=self.name, workflow_dag=workflow_dag, movement_group=movement_group
        )
        current_task = self.motifs[0].build(workflow_dag, phrase_group)
        for motif in self.motifs[1:]:
            motif_task = motif.build(workflow_dag, phrase_group)
            self.workflow_service.chain_tasks(current_task, motif_task)
            current_task = motif_task
        return phrase_group


class PExportDataToStorageMotif(PMotif, Protocol):
    destination_storage_uri: str

    def setup(self, destination_storage_uri: str):
        pass


class PExecuteQueryMotif(PMotif, Protocol):
    sql_query: str

    def setup(self, sql_query: str):
        pass


class PCreateExternalTableMotif(PMotif, Protocol):
    source_storage_uri_prefix: str
    destination_table_uri: str

    def setup(
        self, source_bucket_uri_prefix: str, destination_project_dataset_table: str
    ):
        pass


class PRawToTrustedMotif(PMotif, Protocol):
    pass
