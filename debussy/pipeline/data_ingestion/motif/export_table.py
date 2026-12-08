from debussy.core.motif.motif_base import MotifBase, PClusterMotifMixin
from debussy.core.phrase.protocols import PExportDataToStorageMotif
from debussy.core.tasks import TaskSpec, result_of
from debussy.core.tasks.functions import identity
from debussy.pipeline.data_ingestion.config.movement_parameters.rdbms_data_ingestion import (
    RdbmsDataIngestionMovementParameters,
)
from debussy.pipeline.data_ingestion.config.rdbms_data_ingestion import (
    ConfigRdbmsDataIngestion,
)
from debussy.pipeline.reverse_etl.motif.warehouse_query import WarehouseQueryMotif


class ExportBigQueryQueryToGcsMotif(WarehouseQueryMotif):
    extraction_query_template = """
    EXPORT DATA OPTIONS(overwrite=false,format='PARQUET',uri='{uri}')
    AS {extraction_query}
    """

    def __init__(
        self,
        extraction_query,
        gcs_partition: str,
        name=None,
        connection_id=None,
        **op_kw_args,
    ):
        super().__init__(name, connection_id=connection_id, **op_kw_args)
        self.extraction_query = extraction_query
        self.gcs_partition = gcs_partition

    def setup(self, destination_storage_uri):
        self.destination_storage_uri = destination_storage_uri
        uri = f"{destination_storage_uri}/{self.gcs_partition}/*.parquet"
        self.sql_query = self.extraction_query_template.format(
            uri=uri, extraction_query=self.extraction_query
        )

        return self


class DataprocExportRdbmsTableToGcsMotif(
    MotifBase,
    PClusterMotifMixin,
    PExportDataToStorageMotif,
):
    config: ConfigRdbmsDataIngestion
    cluster_tags = ["dataproc"]
    gcs_connector_version = "2.2.0"
    bigquery_connector_version = "1.2.0"
    spark_bigquery_connector_version = "0.19.1"
    service_account_scopes = ["https://www.googleapis.com/auth/cloud-platform"]
    master_machine_type_uri = "n1-standard-4"
    software_config_image_version = "1.4"
    work_num_instances = 2
    worker_disk_config = {
        "boot_disk_type": "pd-standard",
        "boot_disk_size_gb": 1000,
    }
    endpoint_enable_http_port_access = True
    internal_ip_only = False
    idle_seconds_delete_ttl = 8 * 60  # 8 minutes

    def __init__(
        self,
        movement_parameters: RdbmsDataIngestionMovementParameters,
        gcs_partition: str,
        jdbc_driver,
        jdbc_url,
        main_python_file_uri,
        name=None,
    ) -> None:
        super().__init__(name=name)
        self.gcs_partition = gcs_partition
        self.jdbc_driver = jdbc_driver
        self.jdbc_url = jdbc_url
        self.main_python_file_uri = main_python_file_uri
        self.movement_parameters = movement_parameters
        self.pip_packages = self.config.dataproc_config.get("pip_packages", [])
        self.spark_jars_packages = self.config.dataproc_config.get(
            "spark_jars_packages", ""
        )
        self.service_account_scopes = self.config.dataproc_config.get(
            "service_account_scopes", self.service_account_scopes
        )
        self.cluster_tags = self.config.dataproc_config.get(
            "cluster_tags", self.cluster_tags
        )
        self.gcs_connector_version = self.config.dataproc_config.get(
            "gcs_connector_version", self.gcs_connector_version
        )
        self.bigquery_connector_version = self.config.dataproc_config.get(
            "bigquery_connector_version", self.bigquery_connector_version
        )
        self.spark_bigquery_connector_version = self.config.dataproc_config.get(
            "spark_bigquery_connector_version", self.spark_bigquery_connector_version
        )
        self.master_machine_type_uri = self.config.dataproc_config.get(
            "master_machine_type_uri", self.master_machine_type_uri
        )
        self.software_config_image_version = self.config.dataproc_config.get(
            "software_config_image_version", self.software_config_image_version
        )
        self.endpoint_enable_http_port_access = self.config.dataproc_config.get(
            "endpoint_enable_http_port_access", self.endpoint_enable_http_port_access
        )
        self.internal_ip_only = self.config.dataproc_config.get(
            "internal_ip_only", self.internal_ip_only
        )

    @property
    def config(self) -> ConfigRdbmsDataIngestion:
        return super().config

    @property
    def cluster_name(self):
        # max number of characters for dataproc cluster names is 34
        return (
            f"dby{result_of('cluster_name_id')}"
            f"{self.config.source_name.replace('_', '').lower()[:22]}"
        )

    @property
    def cluster_config(self):
        spark = self.config.environment.spark
        project = spark.project
        region = spark.region
        zone = spark.zone
        # Dataproc takes the bucket name, not a URI.
        staging_bucket = spark.staging_bucket.removeprefix("gs://")

        from google.protobuf.duration_pb2 import Duration

        init_action_timeout = Duration()
        init_action_timeout.FromSeconds(500)
        cluster_config = {
            "temp_bucket": staging_bucket,
            "gce_cluster_config": {
                "zone_uri": zone,
                "subnetwork_uri": self.config.dataproc_config["subnet"],
                "internal_ip_only": self.internal_ip_only,
                "tags": self.cluster_tags,
                "metadata": {
                    "gcs-connector-version": self.gcs_connector_version,
                    "bigquery-connector-version": self.bigquery_connector_version,
                    "spark-bigquery-connector-version": self.spark_bigquery_connector_version,
                    "PIP_PACKAGES": " ".join(self.pip_packages),
                },
                "service_account_scopes": self.service_account_scopes,
            },
            "master_config": {"machine_type_uri": self.master_machine_type_uri},
            "software_config": {
                "image_version": self.software_config_image_version,
                "properties": {
                    "spark:spark.default.parallelism": str(
                        self.config.dataproc_config["parallelism"]
                    ),
                    "spark:spark.sql.shuffle.partitions": str(
                        self.config.dataproc_config["parallelism"]
                    ),
                    "spark:spark.sql.legacy.parquet.int96RebaseModeInWrite": "CORRECTED",
                    "spark:spark.jars.packages": self.spark_jars_packages,
                    "spark:spark.jars.excludes": "net.sourceforge.f2j:arpack_combined_all",
                    "dataproc:dataproc.conscrypt.provider.enable": "false",
                },
            },
            "worker_config": {
                "disk_config": self.worker_disk_config,
                "machine_type_uri": self.config.dataproc_config["machine_type"],
                "num_instances": self.work_num_instances,
            },
            "secondary_worker_config": {
                "disk_config": self.worker_disk_config,
                "machine_type_uri": self.config.dataproc_config["machine_type"],
                "num_instances": self.config.dataproc_config["num_workers"],
            },
            "autoscaling_config": {
                "policy_uri": f"projects/{project}/regions/{region}/autoscalingPolicies/ephemeral-clusters"
            },
            "initialization_actions": [
                {
                    "executable_file": f"gs://goog-dataproc-initialization-actions-{region}/python/pip-install.sh",
                    "execution_timeout": init_action_timeout,
                },
                {
                    "executable_file": f"gs://goog-dataproc-initialization-actions-{region}/connectors/connectors.sh",
                    "execution_timeout": init_action_timeout,
                },
            ],
            "endpoint_config": {
                "enable_http_port_access": self.endpoint_enable_http_port_access
            },
            "lifecycle_config": {
                "idle_delete_ttl": {"seconds": self.idle_seconds_delete_ttl}
            },
        }
        return cluster_config

    def setup(self, destination_storage_uri: str):
        self.destination_storage_uri = destination_storage_uri
        return self

    def tasks(self):
        spark = self.config.environment.spark
        secret_uri = f"{self.config.secret_manager_uri}/versions/latest"
        gcp_conn_id = spark.connection_id
        cluster = {
            "project_id": spark.project,
            "region": spark.region,
            "cluster_name": self.cluster_name,
            "gcp_conn_id": gcp_conn_id,
        }
        return [
            begin_task(self.movement_parameters.name),
            short_id_task("cluster_name_id"),
            TaskSpec(
                name="create_dataproc_cluster",
                action="dataproc.create_cluster",
                params={**cluster, "cluster_config": self.cluster_config},
                templated={"cluster_name"},
            ),
            TaskSpec(
                name="jdbc_to_raw_vault",
                action="dataproc.submit_job",
                params={
                    "job": {
                        "reference": {"project_id": spark.project},
                        "placement": {"cluster_name": self.cluster_name},
                        "pyspark_job": {
                            "main_python_file_uri": self.main_python_file_uri,
                            "args": [
                                self.jdbc_driver,
                                self.jdbc_url,
                                secret_uri,
                                self.config.source_name,
                                self.movement_parameters.extraction_query,
                                "{{ ts_nodash }}",
                                f"{self.destination_storage_uri}/{self.gcs_partition}",
                            ],
                        },
                    },
                    "region": spark.region,
                    "project_id": spark.project,
                    "gcp_conn_id": gcp_conn_id,
                },
                templated={"job"},
            ),
            TaskSpec(
                name="delete_dataproc_cluster",
                action="dataproc.delete_cluster",
                params=cluster,
                templated={"cluster_name"},
                always_run=True,
            ),
        ]


class DataprocServerlessExportRdbmsTableToGcsMotif(
    MotifBase, PExportDataToStorageMotif
):
    config: ConfigRdbmsDataIngestion

    def __init__(
        self,
        movement_parameters: RdbmsDataIngestionMovementParameters,
        gcs_partition: str,
        jdbc_driver,
        jdbc_url,
        main_python_file_uri,
        name=None,
    ) -> None:
        super().__init__(name=name)
        self.gcs_partition = gcs_partition
        self.jdbc_driver = jdbc_driver
        self.jdbc_url = jdbc_url
        self.main_python_file_uri = main_python_file_uri
        self.movement_parameters = movement_parameters
        self.pip_packages = self.config.dataproc_config.get("pip_packages", [])
        self.spark_jars_packages = self.config.dataproc_config.get(
            "spark_jars_packages", ""
        )

    @property
    def config(self) -> ConfigRdbmsDataIngestion:
        return super().config

    @property
    def batch_id(self):
        # max number of characters for dataproc serverless names is 34
        return (
            f"dby{result_of('batch_job_id')}"
            f"-{self.config.source_name.replace('_', '').lower()[:22]}"
            f"-{self.movement_parameters.name.replace('_', '').lower()[:22]}"
        )

    @property
    def batch_config(self):
        secret_uri = f"{self.config.secret_manager_uri}/versions/latest"
        run_ts = "{{ ts_nodash }}"

        batch = {
            "pyspark_batch": {
                "main_python_file_uri": self.main_python_file_uri,
                "args": [
                    self.jdbc_driver,
                    self.jdbc_url,
                    secret_uri,
                    self.config.source_name,
                    self.movement_parameters.extraction_query,
                    run_ts,
                    f"{self.destination_storage_uri}/{self.gcs_partition}",
                ],
                "jar_file_uris": self.spark_jars_packages,
            },
            "environment_config": {
                "execution_config": {
                    "subnetwork_uri": self.config.dataproc_config["subnet"]
                },
            },
        }

        return batch

    def setup(self, destination_storage_uri: str):
        self.destination_storage_uri = destination_storage_uri
        return self

    def tasks(self):
        spark = self.config.environment.spark
        return [
            begin_task(self.movement_parameters.name),
            short_id_task("batch_job_id"),
            TaskSpec(
                name="create_dataproc_serverless",
                action="dataproc.create_batch",
                params={
                    "project_id": spark.project,
                    "batch": self.batch_config,
                    "region": spark.region,
                    "batch_id": self.batch_id,
                    "gcp_conn_id": spark.connection_id,
                },
                templated={"batch", "batch_id"},
            ),
        ]


#: The format of the raw vault's files: what its loads and external tables read.
RAW_VAULT_FILE_FORMAT = "parquet"


class PandasExportRdbmsTableToStorageMotif(MotifBase, PExportDataToStorageMotif):
    """Extract a query to a storage file with pandas: the ``rdbms.to_storage``
    action (locally ``debussy.engine.pandas.rdbms.rdbms_to_storage``, on
    Airflow ``RdbmsToStorageOperator``).

    ``file_format`` is the format of the file, passed to the action. It is
    ``parquet`` and not set from the YAML yet: the rest of the raw vault (the
    BigQuery load job, the external tables, the Dataproc script) reads Parquet
    only, so another format needs those to follow first."""

    config: ConfigRdbmsDataIngestion

    def __init__(
        self,
        movement_parameters: RdbmsDataIngestionMovementParameters,
        gcs_partition: str,
        name=None,
        file_format: str = RAW_VAULT_FILE_FORMAT,
    ) -> None:
        super().__init__(name=name)
        self.movement_parameters = movement_parameters
        self.gcs_partition = gcs_partition
        self.file_format = file_format

    @property
    def config(self) -> ConfigRdbmsDataIngestion:
        return super().config

    def setup(self, destination_storage_uri: str):
        self.destination_storage_uri = destination_storage_uri
        return self

    @property
    def column_types(self) -> dict[str, str]:
        """The type of each column of the raw table, so the Parquet file carries
        the types the table expects whatever the source returns."""
        table = self.movement_parameters.raw_table_definition
        if table is None or table.schema is None:
            return {}
        return {field.name: field.type for field in table.schema.fields}

    def tasks(self):
        return [
            begin_task(self.movement_parameters.name),
            TaskSpec(
                name="rdbms_to_raw_vault",
                action="rdbms.to_storage",
                params={
                    "source_type": self.config.source_type,
                    "connection": self.config.secret_manager_uri,
                    "database": self.config.source_name,
                    "query": self.movement_parameters.extraction_query,
                    "output_uri": f"{self.destination_storage_uri}/{self.gcs_partition}",
                    "gcp_conn_id": self.config.environment.storage_connection_id(
                        self.destination_storage_uri
                    ),
                    "column_types": self.column_types,
                    "file_format": self.file_format,
                },
                templated={"query", "output_uri"},
            ),
        ]


def begin_task(phase: str) -> TaskSpec:
    """The first task of a phase, which returns the run's dates."""
    return TaskSpec(
        name=f"begin_{phase}", action="debussy.begin", params={"phase": phase}
    )


def short_id_task(name: str) -> TaskSpec:
    """A task whose result is a short id unique to the task instance, used to
    name cloud resources."""
    return TaskSpec(
        name=name,
        action=identity,
        params={"value": "{{ ti.id.hex[:8] }}"},
        templated={"value"},
    )
