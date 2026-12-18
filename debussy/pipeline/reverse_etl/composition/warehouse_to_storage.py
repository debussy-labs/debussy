from debussy.core.lifecycle import EndPhrase, StartPhrase
from debussy.pipeline.reverse_etl.composition.base import ReverseEtlBase
from debussy.pipeline.reverse_etl.config import ConfigReverseEtl
from debussy.pipeline.reverse_etl.motif.storage_to_storage import (
    StorageToStorageMotif,
)
from debussy.pipeline.reverse_etl.movement import ReverseEtlMovement
from debussy.pipeline.reverse_etl.movement_parameters import (
    OutputConfig,
    ReverseEtlMovementParameters,
)
from debussy.pipeline.reverse_etl.phrase.storage_to_destination import (
    StorageToDestinationPhrase,
)


class ReverseEtlWarehouseToStorageComposition(ReverseEtlBase):
    """Reverse ETL from the warehouse to a file.

    The composition type is ``reverse_etl_warehouse_to_storage``. The movement's
    ``destination_type`` is ``gcs``, ``sftp`` or ``local`` (see
    ``StorageToStorageMotif``).
    """

    config: ConfigReverseEtl

    def auto_play(self):
        if self.config.load_engine != "pandas" or self.config.spark_config:
            raise ValueError(
                "reverse_etl_warehouse_to_storage copies the exported file: "
                "engine applies to database destinations "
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

    def storage_to_destination_phrase(
        self, movement_parameters: ReverseEtlMovementParameters
    ):
        destination_type = movement_parameters.destination_type.lower()
        storage_to_storage_motif = StorageToStorageMotif(
            name=f"storage_to_{destination_type}",
            destination_type=destination_type,
            destination_uri=movement_parameters.destination_uri,
            destination_connection_id=movement_parameters.destination_connection_id,
            storage_conn_id=self.config.environment.storage_connection_id(
                self.config.environment.reverse_etl_bucket
            ),
        )
        phrase = StorageToDestinationPhrase(
            storage_to_destination_motif=storage_to_storage_motif
        )
        return phrase
