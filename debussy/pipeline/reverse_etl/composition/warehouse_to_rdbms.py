from debussy.core.contracts.table import TimePartitioning
from debussy.core.lifecycle import EndPhrase, StartPhrase
from debussy.core.model.composition import CompositionBase
from debussy.pipeline.reverse_etl.config import ConfigReverseEtl
from debussy.pipeline.reverse_etl.motif.spark_storage_to_rdbms import (
    SparkStorageToRdbmsMotif,
)
from debussy.pipeline.reverse_etl.motif.storage_to_rdbms import (
    StorageToRdbmsQueryMotif,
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

#: destination_type -> database type.
DESTINATION_DATABASES = {
    "mysql": "mysql",
    "postgresql": "postgresql",
    "postgres": "postgresql",
    "sqlite": "sqlite",
    "mssql": "mssql",
    "sqlserver": "mssql",
}


def destination_database(destination_type: str) -> str:
    """The database type of a movement's ``destination_type``."""
    try:
        return DESTINATION_DATABASES[destination_type.lower()]
    except KeyError:
        if destination_type.lower() == "rdbms":
            raise ValueError(
                "destination_type 'rdbms' was MySQL in Debussy 1.x: name the "
                "database instead, for example 'mysql'"
            ) from None
        raise ValueError(
            f"Unsupported destination_type {destination_type!r}: use "
            f"{', '.join(sorted(DESTINATION_DATABASES))}"
        ) from None


class ReverseEtlWarehouseToRdbmsComposition(CompositionBase):
    """Reverse ETL from the warehouse to a database (composition type
    ``reverse_etl_warehouse_to_rdbms``). The movement's ``destination_type``
    names the database: ``mysql``, ``postgresql``, ``sqlite`` or ``mssql`` (or
    ``sqlserver``)."""

    config: ConfigReverseEtl

    def auto_play(self):
        return self.play(self.warehouse_to_rdbms_movement_builder)

    def warehouse_to_rdbms_movement_builder(
        self, movement_parameters: ReverseEtlMovementParameters
    ):
        return self.reverse_etl_movement_builder(
            movement_parameters=movement_parameters
        )

    def reverse_etl_movement_builder(
        self, movement_parameters: ReverseEtlMovementParameters
    ) -> ReverseEtlMovement:
        start_phrase = StartPhrase()
        end_phrase = EndPhrase()
        csv_output_config: OutputConfig = movement_parameters.output_config

        data_warehouse_raw_to_reverse_etl_phrase = (
            self.data_warehouse_raw_to_reverse_etl_phrase(
                partition_type=movement_parameters.reverse_etl_dataset_partition_type,
                partition_field=movement_parameters.reverse_etl_dataset_partition_field,
                connection_id=self.config.environment.warehouse_connection_id,
            )
        )

        data_warehouse_reverse_etl_to_storage_phrase = (
            self.data_warehouse_reverse_etl_to_storage_phrase(
                destination_config=csv_output_config,
                connection_id=self.config.environment.warehouse_connection_id,
            )
        )

        data_storage_to_rdbms_phrase = self.data_storage_to_rdbms_phrase(
            movement_parameters
        )

        name = f"ReverseEtlMovement_{movement_parameters.name}"

        movement = ReverseEtlMovement(
            name=name,
            start_phrase=start_phrase,
            data_warehouse_to_reverse_etl_phrase=data_warehouse_raw_to_reverse_etl_phrase,
            data_warehouse_reverse_etl_to_storage_phrase=data_warehouse_reverse_etl_to_storage_phrase,
            storage_to_destination_phrase=data_storage_to_rdbms_phrase,
            end_phrase=end_phrase,
            sharded_export=True,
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
            name="DataWarehouseReverseEtlToTempToStoragePhrase",
            datawarehouse_reverse_etl_to_temp_table_motif=query_motif,
            export_temp_table_to_storage_motif=export_motif,
        )
        return phrase

    def data_storage_to_rdbms_phrase(
        self, movement_parameters: ReverseEtlMovementParameters
    ):
        build_motif = self.load_motif_builders()[self.config.load_engine]
        return StorageToDestinationPhrase(
            name="StorageToRdbmsDestinationPhrase",
            storage_to_destination_motif=build_motif(movement_parameters),
        )

    def load_motif_builders(self):
        """Load engine -> the builder of its motif (``LOAD_ENGINES``)."""
        return {
            "pandas": self.pandas_storage_to_rdbms,
            "spark": self.spark_storage_to_rdbms,
        }

    def pandas_storage_to_rdbms(
        self, movement_parameters: ReverseEtlMovementParameters
    ) -> StorageToRdbmsQueryMotif:
        output_config: OutputConfig = movement_parameters.output_config
        return StorageToRdbmsQueryMotif(
            name="storage_to_rdbms",
            connection=movement_parameters.destination_connection_id,
            destination_table=movement_parameters.destination_uri,
            rdbms_type=destination_database(movement_parameters.destination_type),
            gcp_conn_id=self.config.environment.warehouse_connection_id,
            file_format=output_config.format.lower(),
            field_delimiter=getattr(output_config, "field_delimiter", ","),
            batch_size=movement_parameters.batch_size,
        )

    def spark_storage_to_rdbms(
        self, movement_parameters: ReverseEtlMovementParameters
    ) -> SparkStorageToRdbmsMotif:
        from debussy.engine.spark.jdbc import jdbc

        if movement_parameters.output_config.format.lower() != "parquet":
            raise ValueError(
                f"Movement {movement_parameters.name}: load_engine spark loads "
                "Parquet files; set output_config.format to PARQUET"
            )
        rdbms_type = destination_database(movement_parameters.destination_type)
        # The job fills {database} from the staged credentials, whose
        # database defaults to the table's schema, as the pandas engine's.
        driver, url = jdbc(rdbms_type, ", or use load_engine pandas")
        return SparkStorageToRdbmsMotif(
            name="storage_to_rdbms",
            movement_name=movement_parameters.name,
            connection=movement_parameters.destination_connection_id,
            destination_table=movement_parameters.destination_uri,
            rdbms_type=rdbms_type,
            jdbc_driver=driver,
            jdbc_url=url,
            gcp_conn_id=self.config.environment.warehouse_connection_id,
            batch_size=movement_parameters.batch_size,
        )

    @classmethod
    def create_from_yaml(
        cls, environment_config_yaml_filepath, composition_config_yaml_filepath
    ):
        config = ConfigReverseEtl.load_from_file(
            composition_config_file_path=composition_config_yaml_filepath,
            env_file_path=environment_config_yaml_filepath,
        )
        return cls(config)
