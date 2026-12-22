from debussy.core.contracts.actions import credentials, rdbms
from debussy.core.contracts.actions import spark as spark_actions
from debussy.core.contracts.tasks import TaskSpec, result_of
from debussy.core.contracts.tasks.registry import short_id_task
from debussy.core.deprecation import deprecated
from debussy.core.lifecycle import begin_task
from debussy.core.model.motif import MotifBase
from debussy.pipeline.reverse_etl.config import ConfigReverseEtl
from debussy.pipeline.reverse_etl.protocols import PStorageToRdbmsMotif

#: The job file of the Spark engine's load (``debussy.engine.spark``).
SPARK_JOB = "storage_to_rdbms.py"
#: The longest table name the staging table keeps of its destination's, so
#: ``<table>__dby_<id>`` fits every database's limit (PostgreSQL: 63).
STAGING_PREFIX_LENGTH = 40


class SparkStorageToRdbmsMotif(MotifBase, PStorageToRdbmsMotif):
    """Load the files the reverse ETL exported into a database table with Spark.

    It runs the job ``debussy.engine.spark.storage_to_rdbms`` on the environment's Spark
    runner (``debussy.core.contracts.actions.spark``), which writes them into a staging
    table in parallel, then ``rdbms.merge`` moves its rows into the destination in one
    transaction and ``rdbms.drop_table`` drops it. The destination's credentials are
    staged as a temporary file (``debussy.connections.staged``).

    Tasks: ``begin_<movement>``, ``spark_id``, ``stage_credentials``, ``start_spark``
    (runners that start a runtime), ``files_to_staging``, ``merge_staging``,
    ``stop_spark``, ``drop_staging`` and ``delete_credentials`` (the last three whatever
    the outcome).
    """

    config: ConfigReverseEtl

    def __init__(
        self,
        movement_name: str,
        connection: str,
        destination_table: str,
        rdbms_type: str,
        jdbc_driver: str,
        jdbc_url: str,
        storage_conn_id: str | None = None,
        batch_size: int | None = None,
        name=None,
        **kwargs,
    ):
        if "gcp_conn_id" in kwargs:
            deprecated(
                f"{type(self).__name__}: gcp_conn_id is now storage_conn_id; "
                "the old name stops working in 3.0"
            )
            storage_conn_id = storage_conn_id or kwargs.pop("gcp_conn_id")
        super().__init__(name=name, **kwargs)
        self.movement_name = movement_name
        self.connection = connection
        self.destination_table = destination_table
        self.rdbms_type = rdbms_type
        self.jdbc_driver = jdbc_driver
        self.jdbc_url = jdbc_url
        self.storage_conn_id = storage_conn_id
        self.batch_size = batch_size

    def setup(self, storage_uri_prefix=None):
        self.storage_file_uri = storage_uri_prefix
        return self

    @property
    def staging_table(self) -> str:
        """``<schema>.<table>__dby_<id>``, unique to the run."""
        schema, dot, table = self.destination_table.rpartition(".")
        name = f"{table[:STAGING_PREFIX_LENGTH]}__dby_{result_of('spark_id')}"
        return f"{schema}{dot}{name}"

    @property
    def job_name(self) -> str:
        """The job's name, unique to the run.

        It has lower case letters, digits and ``-``, at most 33 characters.
        """

        def short(value: str) -> str:
            return "".join(c for c in value.lower() if c.isalnum())[:10]

        return (
            f"dby{result_of('spark_id')}-{short(self.config.name)}"
            f"-{short(self.movement_name)}"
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
        storage_conn_id = environment.storage_connection_id(spark.staging_bucket)
        folder = folder_uri(
            spark.staging_bucket,
            self.config.pipeline.id,
            RUN_ID_TEMPLATE,
            self.movement_name,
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
        database = {
            "connection": self.connection,
            "rdbms_type": self.rdbms_type,
            "storage_conn_id": self.storage_conn_id,
        }
        write_partitions = settings.get("write_partitions")
        tasks = [
            begin_task(self.movement_name),
            short_id_task("spark_id"),
            TaskSpec(
                name="stage_credentials",
                action=credentials.STAGE,
                params={
                    "connection": self.connection,
                    "folder_uri": folder,
                    "database": self.destination_table.rpartition(".")[0] or None,
                    "storage_conn_id": storage_conn_id,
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
        tasks += [
            TaskSpec(
                name="files_to_staging",
                action=spark_actions.SUBMIT,
                params={
                    **common,
                    "main_file_uri": self.main_file_uri(runner, spark.artifact_bucket),
                    "py_file_uris": [],
                    "args": [
                        self.jdbc_driver,
                        self.jdbc_url,
                        result_of("stage_credentials"),
                        self.storage_file_uri,
                        self.staging_table,
                        str(write_partitions or ""),
                        str(self.batch_size or ""),
                    ],
                    "packages": packages,
                    "jar_file_uris": list(settings.get("jar_file_uris") or ()),
                    "properties": properties,
                },
                templated={"name", "args"},
            ),
            TaskSpec(
                name="merge_staging",
                action=rdbms.MERGE,
                params={
                    **database,
                    "source_table": self.staging_table,
                    "table_name": self.destination_table,
                },
                templated={"source_table", "table_name"},
            ),
        ]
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
        tasks += [
            TaskSpec(
                name="drop_staging",
                action=rdbms.DROP_TABLE,
                params={**database, "table_name": self.staging_table},
                templated={"table_name"},
                always_run=True,
            ),
            TaskSpec(
                name="delete_credentials",
                action=credentials.DELETE,
                params={"folder_uri": folder, "storage_conn_id": storage_conn_id},
                templated={"folder_uri"},
                always_run=True,
            ),
        ]
        return tasks
