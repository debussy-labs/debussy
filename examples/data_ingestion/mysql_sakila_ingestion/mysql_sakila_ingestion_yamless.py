"""The Python API: a pipeline built from config objects instead of YAML."""

import datetime as dt

from debussy.core.config.config_dag_parameters import ConfigDagParameters
from debussy.core.config.config_environment import (
    CleanLayer,
    ConfigEnvironment,
    Engines,
    Layers,
    Provider,
    RawLayer,
    ReverseEtlLayer,
    SparkEngine,
    TransientLayer,
    Warehouse,
)
from debussy.orchestrator.airflow import load_dags
from debussy.pipeline.data_ingestion.config.movement_parameters.rdbms_data_ingestion import (
    RdbmsDataIngestionMovementParameters,
)
from debussy.pipeline.data_ingestion.config.movement_parameters.time_partitioned import (
    BigQueryDataPartitioning,
)
from debussy.pipeline.data_ingestion.config.rdbms_data_ingestion import (
    ConfigRdbmsDataIngestion,
)

# Placeholder project and bucket names: replace them with your own.
config_environment = ConfigEnvironment(
    providers={
        "main": Provider(
            type="gcp",
            connection_id="google_cloud_debussy",
            project="my-gcp-project",
            region="us-central1",
            zone="us-central1-a",
        )
    },
    warehouse=Warehouse(type="bigquery", provider="main"),
    layers=Layers(
        transient=TransientLayer(landing_bucket="gs://my-landing-bucket"),
        raw=RawLayer(
            raw_vault_bucket="gs://my-raw-vault-bucket", raw_dataset="debussy_raw"
        ),
        clean=CleanLayer(trusted_dataset="debussy_trusted"),
        reverse_etl=ReverseEtlLayer(
            reverse_etl_dataset="debussy_reverse_etl",
            temp_dataset="debussy_temp",
            reverse_etl_bucket="gs://my-reverse-etl-bucket",
        ),
    ),
    engines=Engines(
        spark=SparkEngine(
            provider="main",
            staging_bucket="gs://my-staging-bucket",
            artifact_bucket="gs://my-artifacts-bucket",
        )
    ),
)

config_dag_parameters = ConfigDagParameters(
    dag_id="mysql_sakila_ingestion_yamless",
    default_args={"owner": "debussy"},
    description="mysql yamless ingestion example from sakila sample relational database",
    start_date=dt.datetime(2006, 2, 15),
    end_date=dt.datetime(2006, 2, 15),
    catchup=True,
    schedule="@daily",
    max_active_runs=1,
    tags=[
        "framework:debussy",
        "project:example",
        "tier:5",
        "source:mysql",
        "type:ingestion",
        "load:incremental",
    ],
)

config_composition = ConfigRdbmsDataIngestion(
    name="mysql_sakila_ingestion_yamless",
    description="mysql ingestion yamless",
    source_type="mysql",
    source_name="sakila",
    source_connection=f"projects/{config_environment.project}/secrets/debussy_mysql_dev",
    extraction_engine="spark",
    spark_config={
        "options": {
            "machine_type": "n1-standard-2",
            "num_workers": 0,
            "subnet": "subnet-cluster-services",
            "parallelism": 60,
        },
    },
    environment=config_environment,
    dag_parameters=config_dag_parameters,
    movements_parameters=[
        RdbmsDataIngestionMovementParameters(
            name="category",
            extract_connection_id="google_cloud_debussy",
            data_partitioning=BigQueryDataPartitioning(
                gcs_partition_schema=(
                    "_load_flag=incr/_ts_window_start={{ logical_date.strftime('%Y-%m-%d 00:00:00') "
                    "}}/_ts_window_end={{ data_interval_end.strftime('%Y-%m-%d 00:00:00') "
                    "}}/_ts_logical={{ logical_date.strftime('%Y-%m-%d %H:%M:%S%z') "
                    "}}/_ts_ingestion={{ run_start.strftime('%Y-%m-%d %H:%M:%S%z') }}"
                ),
                destination_partition="{{ data_interval_start.strftime('%Y%m%d') }}",
            ),
            raw_table_definition={
                "fields": [
                    {
                        "name": "category_id",
                        "data_type": "INT64",
                        "description": "A surrogate primary key used to uniquely identify each category in the table",
                    },
                    {
                        "name": "name",
                        "data_type": "STRING",
                        "description": "The name of the category",
                    },
                    {
                        "name": "last_update",
                        "data_type": "TIMESTAMP",
                        "description": "When the row was created or most recently updated",
                    },
                    {
                        "name": "_load_flag",
                        "data_type": "STRING",
                        "description": "incr = incremental data ingestion; full = full data ingestion",
                    },
                    {
                        "name": "_ts_window_start",
                        "data_type": "TIMESTAMP",
                        "description": "Ingestion window start at source timezone",
                    },
                    {
                        "name": "_ts_window_end",
                        "data_type": "TIMESTAMP",
                        "description": "Ingestion window end at source timezone",
                    },
                    {
                        "name": "_ts_logical",
                        "data_type": "TIMESTAMP",
                        "description": "Airflow logical date",
                    },
                    {
                        "name": "_ts_ingestion",
                        "data_type": "TIMESTAMP",
                        "description": "Clock time at Airflow when the ingestion was executed",
                    },
                    {
                        "name": "_hash_key",
                        "data_type": "STRING",
                        "description": "An MD5 surrogate hash key used to uniquely identify each record of the source",
                    },
                ],
                "partitioning": {
                    "field": "_ts_window_start",
                    "type": "time",
                    "granularity": "DAY",
                },
            },
            extraction_query=(
                "SELECT category_id, name, last_update "
                "FROM sakila.category "
                "WHERE last_update >= '{{ logical_date.strftime('%Y-%m-%d 00:00:00') }}' "
                "AND last_update   <  '{{ data_interval_end.strftime('%Y-%m-%d 00:00:00') }}' "
            ),
        )
    ],
)

load_dags(globals(), pipelines=[config_composition])
