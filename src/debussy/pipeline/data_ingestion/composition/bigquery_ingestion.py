from debussy.pipeline.data_ingestion.composition.base import DataIngestionBase
from debussy.pipeline.data_ingestion.config.bigquery import (
    ConfigBigQueryDataIngestion,
)
from debussy.pipeline.data_ingestion.config.movement_parameters import (
    BigQueryDataIngestionMovementParameters,
)
from debussy.pipeline.data_ingestion.motif.export_table import (
    ExportBigQueryQueryToGcsMotif,
)
from debussy.pipeline.data_ingestion.movement import (
    DataIngestionMovement,
)
from debussy.pipeline.data_ingestion.phrase.ingestion_to_raw_vault import (
    IngestionSourceToRawVaultStoragePhrase,
)


class BigQueryIngestionComposition(DataIngestionBase):
    config: ConfigBigQueryDataIngestion

    def __init__(
        self,
    ):
        super().__init__()

    def auto_play(self):
        return self.play(self.bigquery_ingestion_movement_builder)

    def bigquery_ingestion_movement_builder(
        self, movement_parameters: BigQueryDataIngestionMovementParameters
    ) -> DataIngestionMovement:
        storage_partition = (
            movement_parameters.data_partitioning.storage_partition_schema
        )
        export_motif = ExportBigQueryQueryToGcsMotif(
            storage_partition=storage_partition,
            extraction_query=movement_parameters.extraction_query,
            connection_id=movement_parameters.extract_connection_id,
        )
        ingestion_to_raw_vault_phrase = IngestionSourceToRawVaultStoragePhrase(
            export_data_to_storage_motif=export_motif
        )
        return self.ingestion_movement_builder(
            movement_parameters=movement_parameters,
            ingestion_to_raw_vault_phrase=ingestion_to_raw_vault_phrase,
        )
