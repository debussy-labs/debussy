"""The phrase and motif protocols of the data ingestion pipelines.

They are what a movement expects of its phrases, and a phrase of its motifs.
"""

from typing import Protocol

from debussy.core.config.composition import MovementParametersType
from debussy.core.model.motif import PMotif
from debussy.core.model.phrase import PPhrase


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


class PExportDataToStorageMotif(PMotif, Protocol):
    destination_storage_uri: str

    def setup(self, destination_storage_uri: str):
        pass


class PCreateExternalTableMotif(PMotif, Protocol):
    source_storage_uri_prefix: str
    destination_table_uri: str

    def setup(
        self, source_bucket_uri_prefix: str, destination_project_dataset_table: str
    ):
        pass
