import json
from dataclasses import replace

from debussy.core.config.environment.declarations import (
    warehouse_file_types,
    warehouse_seconds,
)
from debussy.core.contracts import types
from debussy.core.contracts.actions import credentials, rdbms
from debussy.core.contracts.actions import spark as spark_actions
from debussy.core.contracts.tasks import TaskSpec, result_of
from debussy.core.contracts.tasks.registry import short_id_task
from debussy.core.lifecycle import begin_task
from debussy.core.model.motif import MotifBase
from debussy.engine.casts import spark_types
from debussy.pipeline.data_ingestion.config.movement_parameters import (
    RdbmsDataIngestionMovementParameters,
)
from debussy.pipeline.data_ingestion.config.rdbms import (
    ConfigRdbmsDataIngestion,
)
from debussy.pipeline.data_ingestion.protocols import PExportDataToStorageMotif
from debussy.pipeline.reverse_etl.motif.warehouse_query import WarehouseQueryMotif


class ExportBigQueryQueryToGcsMotif(WarehouseQueryMotif):
    extraction_query_template = """
    EXPORT DATA OPTIONS(overwrite=false,format='PARQUET',uri='{uri}')
    AS {extraction_query}
    """

    def __init__(
        self,
        extraction_query,
        storage_partition: str,
        name=None,
        connection_id=None,
        **op_kw_args,
    ):
        super().__init__(name, connection_id=connection_id, **op_kw_args)
        self.extraction_query = extraction_query
        self.storage_partition = storage_partition

    def setup(self, destination_storage_uri):
        self.destination_storage_uri = destination_storage_uri
        uri = f"{destination_storage_uri}/{self.storage_partition}/*.parquet"
        self.sql_query = self.extraction_query_template.format(
            uri=uri, extraction_query=self.extraction_query
        )

        return self


class SparkExportRdbmsTableToStorageMotif(MotifBase, PExportDataToStorageMotif):
    """Extract a query to the raw vault with the Spark engine.

    It runs the job ``debussy.engine.spark.rdbms_to_storage`` on the environment's Spark
    runner (``debussy.core.contracts.actions.spark``), with the source's credentials
    staged as a temporary file (``debussy.connections.staged``).

    Tasks: ``stage_credentials``, ``start_spark`` (runners that start a runtime),
    ``jdbc_to_raw_vault``, ``stop_spark`` and ``delete_credentials`` (both whatever the
    job's outcome).
    """

    config: ConfigRdbmsDataIngestion

    def __init__(
        self,
        movement_parameters: RdbmsDataIngestionMovementParameters,
        storage_partition: str,
        jdbc_driver: str,
        jdbc_url: str,
        name=None,
    ) -> None:
        super().__init__(name=name)
        self.movement_parameters = movement_parameters
        self.storage_partition = storage_partition
        self.jdbc_driver = jdbc_driver
        self.jdbc_url = jdbc_url

    @property
    def config(self) -> ConfigRdbmsDataIngestion:
        return super().config

    def setup(self, destination_storage_uri: str):
        self.destination_storage_uri = destination_storage_uri
        return self

    @property
    def job_name(self) -> str:
        """The job's name, unique to the run.

        It has lower case letters, digits and ``-``, at most 33 characters.
        """

        def short(value: str) -> str:
            return "".join(c for c in value.lower() if c.isalnum())[:10]

        return (
            f"dby{result_of('spark_id')}-{short(self.config.source_name)}"
            f"-{short(self.movement_parameters.name)}"
        )

    def main_file_uri(self, runner: str, artifact_bucket: str) -> str:
        from debussy.engine import spark as spark_engine
        from debussy.routing import spark as spark_runners

        settings = self.config.spark_settings
        if settings.get("main_file_uri"):
            return settings["main_file_uri"]
        if spark_runners.uses_packaged_files(runner):
            return spark_engine.packaged_file(SPARK_JOB)
        return spark_engine.artifact_uri(artifact_bucket, SPARK_JOB)

    def tasks(self):
        from debussy.connections.staged import RUN_ID_TEMPLATE, folder_uri
        from debussy.routing import spark as spark_runners

        environment = self.config.environment
        spark = environment.engine("spark")
        runner = self.config.spark_runner()
        settings = self.config.spark_settings
        folder = folder_uri(
            spark.staging_bucket,
            self.config.pipeline.id,
            RUN_ID_TEMPLATE,
            self.movement_parameters.name,
        )
        common = {
            "runner": runner,
            "name": self.job_name,
            "project": spark.project,
            "region": spark.region,
            "zone": spark.zone,
            "connection_id": spark.connection_id,
            "staging_bucket": spark.staging_bucket,
            "options": {**spark.options, **(settings.get("options") or {})},
        }
        packages = list(settings.get("packages") or ())
        properties = dict(settings.get("properties") or {})
        runtime = spark_runners.has_runtime(runner)
        tasks = [
            begin_task(self.movement_parameters.name),
            short_id_task("spark_id"),
            TaskSpec(
                name="stage_credentials",
                action=credentials.STAGE,
                params={
                    "connection": self.config.source_connection,
                    "folder_uri": folder,
                    "database": self.config.source_name,
                    "storage_conn_id": environment.storage_connection_id(
                        spark.staging_bucket
                    ),
                },
                templated={"folder_uri"},
            ),
        ]
        if runtime:
            tasks.append(
                TaskSpec(
                    name="start_spark",
                    action=spark_actions.START,
                    params={**common, "packages": packages, "properties": properties},
                    templated={"name"},
                )
            )
        tasks.append(
            TaskSpec(
                name="jdbc_to_raw_vault",
                action=spark_actions.SUBMIT,
                params={
                    **common,
                    "main_file_uri": self.main_file_uri(runner, spark.artifact_bucket),
                    "py_file_uris": [],
                    "args": [
                        self.jdbc_driver,
                        self.jdbc_url,
                        result_of("stage_credentials"),
                        self.movement_parameters.extraction_query,
                        "{{ ts_nodash }}",
                        f"{self.destination_storage_uri}/{self.storage_partition}",
                        json.dumps(
                            spark_column_types(self.movement_parameters, environment)
                        ),
                    ],
                    "packages": packages,
                    "jar_file_uris": list(settings.get("jar_file_uris") or ()),
                    "properties": properties,
                },
                templated={"name", "args"},
            )
        )
        if runtime:
            tasks.append(
                TaskSpec(
                    name="stop_spark",
                    action=spark_actions.STOP,
                    params=common,
                    templated={"name"},
                    always_run=True,
                )
            )
        tasks.append(
            TaskSpec(
                name="delete_credentials",
                action=credentials.DELETE,
                params={
                    "folder_uri": folder,
                    "storage_conn_id": environment.storage_connection_id(
                        spark.staging_bucket
                    ),
                },
                templated={"folder_uri"},
                always_run=True,
            )
        )
        return tasks


#: The job file of the Spark engine's RDBMS extraction (``debussy.engine.spark``).
SPARK_JOB = "rdbms_to_storage.py"

#: Old names of the Spark motif, from when it ran on Dataproc only.
DataprocExportRdbmsTableToGcsMotif = SparkExportRdbmsTableToStorageMotif
DataprocServerlessExportRdbmsTableToGcsMotif = SparkExportRdbmsTableToStorageMotif


#: The format of the raw vault's files: what its loads and external tables read.
RAW_VAULT_FILE_FORMAT = "parquet"


class PandasExportRdbmsTableToStorageMotif(MotifBase, PExportDataToStorageMotif):
    """Extract a query to a storage file with pandas.

    It is the ``rdbms.to_storage`` action (locally
    ``debussy.engine.pandas.rdbms.rdbms_to_storage``, on Airflow
    ``RdbmsToStorageOperator``).

    ``file_format`` is the format of the file, passed to the action. It is
    ``parquet`` and not set from the YAML yet: the rest of the raw vault (the
    BigQuery load job, the external tables, the Spark job) reads Parquet
    only, so another format needs those to follow first.
    """

    config: ConfigRdbmsDataIngestion

    def __init__(
        self,
        movement_parameters: RdbmsDataIngestionMovementParameters,
        storage_partition: str,
        name=None,
        file_format: str = RAW_VAULT_FILE_FORMAT,
    ) -> None:
        super().__init__(name=name)
        self.movement_parameters = movement_parameters
        self.storage_partition = storage_partition
        self.file_format = file_format

    @property
    def config(self) -> ConfigRdbmsDataIngestion:
        return super().config

    def setup(self, destination_storage_uri: str):
        self.destination_storage_uri = destination_storage_uri
        return self

    @property
    def column_types(self) -> dict[str, str]:
        return column_types(self.movement_parameters, self.config.environment)

    def tasks(self):
        return [
            begin_task(self.movement_parameters.name),
            TaskSpec(
                name="rdbms_to_raw_vault",
                action=rdbms.TO_STORAGE,
                params={
                    "source_type": self.config.source_type,
                    "connection": self.config.source_connection,
                    "database": self.config.source_name,
                    "query": self.movement_parameters.extraction_query,
                    "output_uri": f"{self.destination_storage_uri}/{self.storage_partition}",
                    "storage_conn_id": self.config.environment.storage_connection_id(
                        self.destination_storage_uri
                    ),
                    "column_types": self.column_types,
                    "type_system": types.ISO,
                    "file_format": self.file_format,
                },
                templated={"query", "output_uri"},
            ),
        ]


def column_types(movement_parameters, environment) -> dict[str, str]:
    """The ISO type of each column of the raw vault's files, but the arrays.

    They are the types of the raw table whatever the source returns (both engines cast
    to them), except those the warehouse of ``environment`` reads as another type.
    """
    table = movement_parameters.raw_table_definition
    if table is None or table.schema is None:
        return {}
    warehouse = environment.warehouse
    name = warehouse.type if warehouse else None
    file_types = warehouse_file_types(name)
    most = warehouse_seconds(name)

    def file_type(text: str) -> str:
        kind = types.parse(text)
        if types.is_exact_time(kind):
            # The warehouse warns when it creates the table with fewer digits.
            kind = replace(kind, precision=min(kind.precision or 0, most))
            text = str(kind)
        return text if types.is_exact_time(kind) else file_types.get(kind.name, text)

    return {
        field.name: file_type(field.type)
        for field in table.schema.fields
        if field.mode != types.REPEATED
    }


def spark_column_types(movement_parameters, environment) -> dict[str, str]:
    """The ``column_types`` as the Spark job takes them.

    A ``TIME`` that the files hold as a timestamp is ``TIME AS TIMESTAMP``: the job reads
    it as text, because Spark reads a time of day with milliseconds.
    """
    kinds = column_types(movement_parameters, environment)
    casts = spark_types(kinds)
    if not kinds:
        return casts
    for field in movement_parameters.raw_table_definition.schema.fields:
        is_time = field.name in kinds and types.parse(field.type).name == "TIME"
        if is_time and types.parse(kinds[field.name]).name == "TIMESTAMP":
            casts[field.name] = "TIME AS TIMESTAMP"
    return casts
