from collections.abc import Callable

from debussy.core.model.motif import PMotif
from debussy.pipeline.data_ingestion.composition.base import DataIngestionBase
from debussy.pipeline.data_ingestion.config.movement_parameters import (
    RdbmsDataIngestionMovementParameters,
)
from debussy.pipeline.data_ingestion.config.rdbms import (
    ConfigRdbmsDataIngestion,
)
from debussy.pipeline.data_ingestion.motif.export_table import (
    PandasExportRdbmsTableToStorageMotif,
    SparkExportRdbmsTableToStorageMotif,
)
from debussy.pipeline.data_ingestion.movement import (
    DataIngestionMovement,
)
from debussy.pipeline.data_ingestion.phrase.ingestion_to_raw_vault import (
    IngestionSourceToRawVaultStoragePhrase,
)


class RdbmsIngestionComposition(DataIngestionBase):
    """RDBMS ingestion: one movement per table, whatever the source type.

    Each extraction engine has a motif builder (``extraction_motif_builders``).
    What depends on the source type stays with the engine, which reads it from the
    database's entry (``debussy.routing.database``): the JDBC driver for Spark
    (``debussy.engine.spark.jdbc``), the SQLAlchemy driver for pandas
    (``debussy.engine.pandas.rdbms.connection_url``).
    """

    config: ConfigRdbmsDataIngestion

    def auto_play(self):
        return self.play(self.rdbms_ingestion_movement_builder)

    def extraction_motif_builders(
        self,
    ) -> dict[str, Callable[[RdbmsDataIngestionMovementParameters], PMotif]]:
        """The motif that extracts a table to the raw vault, per engine.

        A new engine adds an entry here and its name to
        ``EXTRACTION_ENGINES`` in the config.
        """
        return {
            "pandas": self.pandas_export_rdbms_table_to_storage,
            "spark": self.spark_export_rdbms_table_to_storage,
        }

    def rdbms_ingestion_movement_builder(
        self, movement_parameters: RdbmsDataIngestionMovementParameters
    ) -> DataIngestionMovement:
        return self.ingestion_movement_builder(
            movement_parameters=movement_parameters,
            ingestion_to_raw_vault_phrase=self.rdbms_ingestion_to_raw_vault_phrase(
                movement_parameters
            ),
        )

    def rdbms_ingestion_to_raw_vault_phrase(
        self, movement_parameters: RdbmsDataIngestionMovementParameters
    ):
        build_motif = self.extraction_motif_builders()[self.config.extraction_engine]
        return IngestionSourceToRawVaultStoragePhrase(
            export_data_to_storage_motif=build_motif(movement_parameters)
        )

    def jdbc(self) -> tuple[str, str]:
        """The JDBC driver and URL of the source, for the Spark engine.

        The URL keeps its ``{host}``, ``{database}``... placeholders: the job fills them
        from the staged credentials, whose ``database`` is the connection's and, when
        it has none, the source's name.
        """
        from debussy.engine.spark.jdbc import jdbc

        return jdbc(self.config.source_type.lower(), ", or use engine: pandas")

    def spark_export_rdbms_table_to_storage(
        self, movement_parameters: RdbmsDataIngestionMovementParameters
    ):
        jdbc_driver, jdbc_url = self.jdbc()
        return SparkExportRdbmsTableToStorageMotif(
            movement_parameters=movement_parameters,
            storage_partition=movement_parameters.data_partitioning.storage_partition_schema,
            jdbc_driver=jdbc_driver,
            jdbc_url=jdbc_url,
        )

    def pandas_export_rdbms_table_to_storage(
        self, movement_parameters: RdbmsDataIngestionMovementParameters
    ):
        return PandasExportRdbmsTableToStorageMotif(
            movement_parameters=movement_parameters,
            storage_partition=movement_parameters.data_partitioning.storage_partition_schema,
        )
