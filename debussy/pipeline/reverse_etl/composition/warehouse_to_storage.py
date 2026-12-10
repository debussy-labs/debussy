from debussy.core.contracts.table import TimePartitioning
from debussy.core.lifecycle import EndPhrase, StartPhrase
from debussy.core.model.composition import CompositionBase
from debussy.pipeline.reverse_etl.config import ConfigReverseEtl
from debussy.pipeline.reverse_etl.motif.storage_to_storage import (
    StorageToStorageMotif,
)
from debussy.pipeline.reverse_etl.motif.warehouse_extract import extract_motif
from debussy.pipeline.reverse_etl.motif.warehouse_query import (
    WarehouseQueryMotif,
)
from debussy.pipeline.reverse_etl.movement import ReverseEtlMovement
from debussy.pipeline.reverse_etl.movement_parameters import (
    OutputConfig,
    ReverseEtlMovementParameters,
)
from debussy.pipeline.reverse_etl.phrase.reverse_etl_to_storage import (
    DataWarehouseReverseEtlToTempToStoragePhrase,
)
from debussy.pipeline.reverse_etl.phrase.storage_to_destination import (
    StorageToDestinationPhrase,
)
from debussy.pipeline.reverse_etl.phrase.warehouse_to_reverse_etl import (
    DataWarehouseToReverseEtlPhrase,
)


class ReverseEtlWarehouseToStorageComposition(CompositionBase):
    """Reverse ETL from the warehouse to a file (composition type
    ``reverse_etl_warehouse_to_storage``). The movement's ``destination_type``
    is ``gcs``, ``sftp`` or ``local`` (see ``StorageToStorageMotif``)."""

    config: ConfigReverseEtl

    def auto_play(self):
        if self.config.load_engine != "pandas" or self.config.spark_config:
            raise ValueError(
                "reverse_etl_warehouse_to_storage copies the exported file: "
                "load_engine and spark_config apply to database destinations "
                "(reverse_etl_warehouse_to_rdbms)"
            )
        return self.play(self.warehouse_to_storage_movement_builder)

    def warehouse_to_storage_movement_builder(
        self, movement_parameters: ReverseEtlMovementParameters
    ):
        storage_to_destination_phrase = self.storage_to_destination_phrase(
            movement_parameters
        )
        return self.reverse_etl_movement_builder(
            storage_to_destination_phrase=storage_to_destination_phrase,
            movement_parameters=movement_parameters,
        )

    def reverse_etl_movement_builder(
        self,
        storage_to_destination_phrase,
        movement_parameters: ReverseEtlMovementParameters,
    ) -> ReverseEtlMovement:
        start_phrase = StartPhrase()
        end_phrase = EndPhrase()
        output_config: OutputConfig = movement_parameters.output_config
        data_warehouse_raw_to_reverse_etl_phrase = (
            self.data_warehouse_raw_to_reverse_etl_phrase(
                partition_type=movement_parameters.reverse_etl_dataset_partition_type,
                partition_field=movement_parameters.reverse_etl_dataset_partition_field,
                connection_id=self.config.environment.warehouse_connection_id,
            )
        )
        data_warehouse_reverse_etl_to_storage_phrase = (
            self.data_warehouse_reverse_etl_to_storage_phrase(
                destination_config=output_config,
                connection_id=self.config.environment.warehouse_connection_id,
            )
        )

        name = f"ReverseEtlMovement_{movement_parameters.name}"
        movement = ReverseEtlMovement(
            name=name,
            start_phrase=start_phrase,
            data_warehouse_to_reverse_etl_phrase=data_warehouse_raw_to_reverse_etl_phrase,
            data_warehouse_reverse_etl_to_storage_phrase=data_warehouse_reverse_etl_to_storage_phrase,
            storage_to_destination_phrase=storage_to_destination_phrase,
            end_phrase=end_phrase,
        )
        movement.setup(movement_parameters)
        return movement

    def data_warehouse_raw_to_reverse_etl_phrase(
        self, partition_type, partition_field, connection_id
    ):
        time_partitioning = TimePartitioning(type=partition_type, field=partition_field)
        query_motif = WarehouseQueryMotif(
            name="query_to_reverse_etl_table",
            write_mode="append",
            create_mode="if_needed",
            time_partitioning=time_partitioning,
            connection_id=connection_id,
        )
        phrase = DataWarehouseToReverseEtlPhrase(dw_to_reverse_etl_motif=query_motif)
        return phrase

    def data_warehouse_reverse_etl_to_storage_phrase(
        self, destination_config: OutputConfig, connection_id
    ):
        query_motif = WarehouseQueryMotif(
            name="reverse_etl_table_to_temp_table",
            write_mode="truncate",
            create_mode="if_needed",
            connection_id=connection_id,
        )

        export_motif = extract_motif(
            destination_config,
            name="export_temp_table_to_storage",
            connection_id=connection_id,
        )
        phrase = DataWarehouseReverseEtlToTempToStoragePhrase(
            name="DataWarehouseReverseEtlToStoragePhrase",
            datawarehouse_reverse_etl_to_temp_table_motif=query_motif,
            export_temp_table_to_storage_motif=export_motif,
        )
        return phrase

    def storage_to_destination_phrase(
        self, movement_parameters: ReverseEtlMovementParameters
    ):
        destination_type = movement_parameters.destination_type.lower()
        storage_to_storage_motif = StorageToStorageMotif(
            name=f"storage_to_{destination_type}",
            destination_type=destination_type,
            destination_uri=movement_parameters.destination_uri,
            destination_connection_id=movement_parameters.destination_connection_id,
            gcp_conn_id=self.config.environment.warehouse_connection_id,
        )
        phrase = StorageToDestinationPhrase(
            storage_to_destination_motif=storage_to_storage_motif
        )
        return phrase
