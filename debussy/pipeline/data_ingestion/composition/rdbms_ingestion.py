from collections.abc import Callable

from debussy.core.motif.motif_base import PMotif
from debussy.pipeline.data_ingestion.composition.base import DataIngestionBase
from debussy.pipeline.data_ingestion.config.movement_parameters.rdbms_data_ingestion import (
    RdbmsDataIngestionMovementParameters,
)
from debussy.pipeline.data_ingestion.config.rdbms_data_ingestion import (
    ConfigRdbmsDataIngestion,
)
from debussy.pipeline.data_ingestion.motif.export_table import (
    PandasExportRdbmsTableToStorageMotif,
    SparkExportRdbmsTableToStorageMotif,
)
from debussy.pipeline.data_ingestion.movement.data_ingestion import (
    DataIngestionMovement,
)
from debussy.pipeline.data_ingestion.phrase.ingestion_to_raw_vault import (
    IngestionSourceToRawVaultStoragePhrase,
)

#: JDBC driver and URL of each source type the Spark engine supports. The
#: job fills ``{host}``, ``{port}`` and ``{path}`` from the staged
#: credentials. The driver's jar comes with the job's ``packages`` (or the
#: cluster's libraries).
JDBC = {
    "mysql": ("com.mysql.cj.jdbc.Driver", "jdbc:mysql://{host}:{port}/{database}"),
    "mssql": (
        "com.microsoft.sqlserver.jdbc.SQLServerDriver",
        "jdbc:sqlserver://{host}:{port};databaseName={database}",
    ),
    "postgresql": (
        "org.postgresql.Driver",
        "jdbc:postgresql://{host}:{port}/{database}",
    ),
    "sqlite": ("org.sqlite.JDBC", "jdbc:sqlite:{path}"),
}


class RdbmsIngestionComposition(DataIngestionBase):
    """RDBMS ingestion: one movement per table, whatever the source type.

    Each extraction engine has a motif builder (``extraction_motif_builders``).
    What depends on the source type stays with the engine: the JDBC driver for
    Spark (``JDBC``), the SQLAlchemy driver for pandas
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
        """The JDBC driver and URL of the source, for the Spark engine."""
        source_type = self.config.source_type.lower()
        try:
            driver, url = JDBC[source_type]
        except KeyError:
            raise ValueError(
                f"extraction_engine spark does not support source_type "
                f"{source_type!r}; expected one of {sorted(JDBC)}, or use "
                "extraction_engine pandas"
            ) from None
        return driver, url.replace("{database}", self.config.source_name)

    def spark_export_rdbms_table_to_storage(
        self, movement_parameters: RdbmsDataIngestionMovementParameters
    ):
        jdbc_driver, jdbc_url = self.jdbc()
        return SparkExportRdbmsTableToStorageMotif(
            movement_parameters=movement_parameters,
            gcs_partition=movement_parameters.data_partitioning.gcs_partition_schema,
            jdbc_driver=jdbc_driver,
            jdbc_url=jdbc_url,
        )

    def pandas_export_rdbms_table_to_storage(
        self, movement_parameters: RdbmsDataIngestionMovementParameters
    ):
        return PandasExportRdbmsTableToStorageMotif(
            movement_parameters=movement_parameters,
            gcs_partition=movement_parameters.data_partitioning.gcs_partition_schema,
        )
