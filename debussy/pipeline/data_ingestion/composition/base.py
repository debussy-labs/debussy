from debussy.core.composition.composition_base import CompositionBase
from debussy.core.phrase.utils.end import EndPhrase
from debussy.core.phrase.utils.start import StartPhrase
from debussy.pipeline.data_ingestion.config.base import ConfigDataIngestionBase
from debussy.pipeline.data_ingestion.config.movement_parameters.time_partitioned import (
    TimePartitionedDataIngestionMovementParameters,
)
from debussy.pipeline.data_ingestion.motif.create_update_table_schema import (
    CreateTableMotif,
)
from debussy.pipeline.data_ingestion.motif.load_table import (
    LoadStorageToTableMotif,
)
from debussy.pipeline.data_ingestion.movement.data_ingestion import (
    DataIngestionMovement,
)
from debussy.pipeline.data_ingestion.phrase.create_update_table_phrase import (
    CreateOrUpdateRawTablePhrase,
)
from debussy.pipeline.data_ingestion.phrase.raw_vault_to_raw import (
    RawVaultStorageLoadToDataWarehouseRawPhrase,
)


class DataIngestionBase(CompositionBase):
    config: ConfigDataIngestionBase

    def ingestion_movement_builder(
        self,
        movement_parameters: TimePartitionedDataIngestionMovementParameters,
        ingestion_to_raw_vault_phrase,
    ) -> DataIngestionMovement:
        start_phrase = StartPhrase()
        create_or_update_table_phrase = self.create_or_update_table_phrase(
            table_definition=movement_parameters.raw_table_definition
        )
        gcs_partition = movement_parameters.data_partitioning.gcs_partition_schema
        raw_vault_to_raw_table_phrase = self.raw_vault_to_raw_table_phrase(
            movement_parameters, gcs_partition
        )
        end_phrase = EndPhrase()

        name = f"DataIngestionMovement_{movement_parameters.name}"
        movement = DataIngestionMovement(
            name=name,
            start_phrase=start_phrase,
            create_or_update_table_phrase=create_or_update_table_phrase,
            ingestion_source_to_raw_vault_storage_phrase=ingestion_to_raw_vault_phrase,
            raw_vault_storage_to_data_warehouse_raw_phrase=raw_vault_to_raw_table_phrase,
            end_phrase=end_phrase,
        )
        movement.setup(movement_parameters)
        return movement

    def raw_vault_to_raw_table_phrase(
        self,
        movement_parameters: TimePartitionedDataIngestionMovementParameters,
        gcs_partition,
    ):
        source_uri_prefix = (
            f"gs://{self.config.environment.raw_vault_bucket}/"
            f"{self.config.source_type}/{self.config.source_name}/{movement_parameters.name}"
        )
        load_motif = self.load_raw_vault_to_raw_table_motif(
            connection_id=self.config.environment.warehouse_connection_id,
            source_uri_prefix=source_uri_prefix,
            storage_partition=gcs_partition,
            destination_partition=movement_parameters.data_partitioning.destination_partition,
            table_definition=movement_parameters.raw_table_definition,
        )
        raw_vault_to_raw_table_phrase = RawVaultStorageLoadToDataWarehouseRawPhrase(
            load_table_from_storage_motif=load_motif
        )
        return raw_vault_to_raw_table_phrase

    def load_raw_vault_to_raw_table_motif(
        self,
        connection_id,
        source_uri_prefix,
        storage_partition,
        destination_partition,
        table_definition,
    ):
        hive_options = {"mode": "AUTO", "sourceUriPrefix": source_uri_prefix}
        motif = LoadStorageToTableMotif(
            name="load_raw_vault_to_raw_table",
            storage_partition=storage_partition,
            destination_partition=destination_partition,
            source_format="PARQUET",
            write_mode="truncate",
            create_mode="if_needed",
            hive_partitioning_options=hive_options,
            table_definition=table_definition,
            schema_update_options=None,
            connection_id=connection_id,
        )
        return motif

    def create_or_update_table_phrase(self, table_definition):
        create_table_motif = CreateTableMotif(
            table=table_definition,
            connection_id=self.config.environment.warehouse_connection_id,
        )
        create_or_update_table_phrase = CreateOrUpdateRawTablePhrase(
            create_table_motif=create_table_motif
        )
        return create_or_update_table_phrase
