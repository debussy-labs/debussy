"""``load_dags``: YAML and Python pipelines build the same DAGs."""

import copy
import datetime as dt
from pathlib import Path

import inject
import pytest

pytest.importorskip("airflow")

import yaml
from airflow.configuration import conf

from debussy.core.config.dag_parameters import ConfigDagParameters
from debussy.core.config.environment import ConfigEnvironment
from debussy.orchestrator.airflow import load_dags
from debussy.pipeline.data_ingestion.config.movement_parameters import (
    BigQueryDataPartitioning,
    RdbmsDataIngestionMovementParameters,
)
from debussy.pipeline.data_ingestion.config.rdbms import (
    ConfigRdbmsDataIngestion,
)
from tests.characterization.dag_snapshot import dag_to_snapshot, dump

ENVIRONMENT = {
    "name": "test",
    "platform": {
        "type": "gcp",
        "connection_id": "google_cloud_debussy",
        "project": "p",
        "region": "r",
        "zone": "z",
    },
    "warehouse": {"type": "bigquery"},
    "layers": {
        "transient": {"landing_bucket": "landing"},
        "raw": {"raw_vault_bucket": "raw-vault-bucket", "raw_dataset": "raw"},
        "clean": {"trusted_dataset": "trusted"},
        "reverse_etl": {
            "reverse_etl_dataset": "reverse_etl",
            "temp_dataset": "temp",
            "reverse_etl_bucket": "reverse-etl-bucket",
        },
    },
    "engines": {"spark": {"staging_bucket": "staging", "artifact_bucket": "artifacts"}},
}
TABLE = {
    "fields": [
        {"name": "id", "data_type": "INT64", "description": "key"},
        {"name": "last_update", "data_type": "TIMESTAMP", "description": "updated"},
    ],
    "partitioning": {"field": "last_update", "type": "time", "granularity": "DAY"},
}
DAG = {
    "dag_id": "twin",
    "description": "twin",
    "catchup": False,
    "schedule": "@daily",
    "max_active_runs": 1,
    "start_date": {"year": 2006, "month": 2, "day": 15},
    "tags": ["a", "b"],
    "default_args": {"owner": "debussy"},
}
DATAPROC = {
    "machine_type": "n1-standard-2",
    "num_workers": 0,
    "parallelism": 4,
    "subnet": "sn",
}
PARTITIONING = {
    "storage_partition_schema": "_load_flag=incr/_ts={{ logical_date }}",
    "destination_partition": "{{ logical_date.strftime('%Y%m%d') }}",
}
QUERY = "SELECT id, last_update FROM sakila.t"


@pytest.fixture(autouse=True)
def airflow_conf(tmp_path, monkeypatch):
    previous = conf.get("core", "dags_folder")
    conf.set("core", "dags_folder", str(tmp_path))
    monkeypatch.setenv("AIRFLOW_CONN_GOOGLE_CLOUD_DEBUSSY", "google-cloud-platform://")
    inject.clear()
    yield tmp_path
    inject.clear()
    conf.set("core", "dags_folder", previous)


def _write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data), encoding="utf-8")


def _yaml_pipeline(root, name="twin", composition_type="rdbms_ingestion"):
    _write(root / "environment.yaml", ENVIRONMENT)
    _write(root / "pipelines" / "schemas" / "t.yaml", TABLE)
    _write(
        root / "pipelines" / f"{name}.yaml",
        {
            "composition_type": composition_type,
            "name": name,
            "source_name": "sakila",
            "source_type": "mysql",
            "description": "twin",
            "secret_manager_uri": "projects/p/secrets/s",
            "dataproc_config": DATAPROC,
            "dag_parameters": {**DAG, "dag_id": name},
            "ingestion_parameters": [
                {
                    "name": "t",
                    "extraction_query": QUERY,
                    "extract_connection_id": "google_cloud_debussy",
                    "raw_table_definition": str(root / "pipelines/schemas/t.yaml"),
                    "data_partitioning": PARTITIONING,
                }
            ],
        },
    )


def _python_config(name="twin"):
    return ConfigRdbmsDataIngestion(
        name=name,
        description="twin",
        source_type="mysql",
        source_name="sakila",
        secret_manager_uri="projects/p/secrets/s",
        dataproc_config=dict(DATAPROC),
        environment=ConfigEnvironment.load_from_dict(ENVIRONMENT),
        dag_parameters=ConfigDagParameters(
            dag_id=name,
            description="twin",
            catchup=False,
            schedule="@daily",
            max_active_runs=1,
            start_date=dt.datetime(2006, 2, 15),
            tags=["a", "b"],
            default_args={"owner": "debussy"},
        ),
        movements_parameters=[
            RdbmsDataIngestionMovementParameters(
                name="t",
                extract_connection_id="google_cloud_debussy",
                data_partitioning=BigQueryDataPartitioning(**PARTITIONING),
                raw_table_definition=copy.deepcopy(TABLE),
                extraction_query=QUERY,
            )
        ],
    )


def test_yaml_and_python_pipelines_build_the_same_dag(airflow_conf):
    _yaml_pipeline(airflow_conf)
    from_yaml = {}
    load_dags(from_yaml, pipelines_dir="pipelines", environment_file="environment.yaml")
    from_python = {}
    load_dags(from_python, pipelines=[_python_config()])

    assert list(from_yaml) == list(from_python) == ["twin"]
    replacements = [(str(airflow_conf), "<DAGS_FOLDER>")]
    assert dump(dag_to_snapshot(from_yaml["twin"], replacements)) == dump(
        dag_to_snapshot(from_python["twin"], replacements)
    )


def test_yaml_files_without_composition_type_are_ignored(airflow_conf):
    _yaml_pipeline(airflow_conf)
    namespace = {}
    load_dags(namespace, pipelines_dir="pipelines", environment_file="environment.yaml")
    assert list(namespace) == ["twin"]  # the table schema YAML was not a pipeline


def test_duplicate_dag_id_is_an_error(airflow_conf):
    _yaml_pipeline(airflow_conf)
    with pytest.raises(ValueError, match="Duplicate dag id 'twin'"):
        load_dags(
            {},
            pipelines_dir="pipelines",
            environment_file="environment.yaml",
            pipelines=[_python_config()],
            strict=True,
        )


def test_duplicate_dag_id_keeps_the_first_pipeline(airflow_conf, caplog):
    _yaml_pipeline(airflow_conf)
    namespace = {}
    dags = load_dags(
        namespace,
        pipelines_dir="pipelines",
        environment_file="environment.yaml",
        pipelines=[_python_config()],
    )
    assert list(namespace) == ["twin"]
    assert len(dags) == 1
    assert "Duplicate dag id 'twin'" in caplog.text


def test_unknown_composition_type_is_an_error(airflow_conf):
    _yaml_pipeline(airflow_conf, composition_type="nope")
    with pytest.raises(ValueError, match="unknown composition_type 'nope'"):
        load_dags(
            {},
            pipelines_dir="pipelines",
            environment_file="environment.yaml",
            strict=True,
        )


def test_a_broken_pipeline_does_not_hide_the_others(airflow_conf, caplog):
    _yaml_pipeline(airflow_conf, composition_type="nope")
    namespace = {}
    load_dags(
        namespace,
        pipelines_dir="pipelines",
        environment_file="environment.yaml",
        pipelines=[_python_config("other")],
    )
    assert list(namespace) == ["other"]
    assert "unknown composition_type 'nope'" in caplog.text
    assert "skipped 1 pipeline(s)" in caplog.text


def test_pipelines_dir_needs_an_environment_file():
    with pytest.raises(ValueError, match="environment_file"):
        load_dags({}, pipelines_dir="pipelines")


def test_pandas_rdbms_ingestion_runs_as_an_operator(airflow_conf, monkeypatch):
    from debussy.core.config.loading import load_yaml_pipeline
    from debussy.orchestrator.airflow.dag.loader import build_dag
    from debussy.orchestrator.airflow.operators.rdbms import RdbmsToStorageOperator

    root = Path(__file__).resolve().parents[1]
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(root))
    config, composition_cls = load_yaml_pipeline(
        root / "examples/data_ingestion/sqlite_sakila_ingestion/composition.yaml",
        root / "examples/environment.yaml",
    )
    dag = build_dag(config, composition_cls)
    inject.clear()

    [task] = [t for t in dag.tasks if t.task_id.endswith("rdbms_to_raw_vault")]
    assert isinstance(task, RdbmsToStorageOperator)
    assert (task.source_type, task.database) == ("sqlite", "sakila")
    assert not any("dataproc" in t.task_id for t in dag.tasks)


def test_a_split_pipeline_gives_one_dag_per_movement(airflow_conf, monkeypatch):
    monkeypatch.setenv("DEBUSSY__PROJECT", "p")
    examples = Path(__file__).resolve().parents[1] / "examples"
    namespace = {}
    dags = load_dags(
        namespace,
        pipelines_dir=examples / "data_ingestion/sqlite_sakila_ingestion",
        environment_file=examples / "environment.yaml",
        strict=True,
    )
    split = [
        dag.dag_id
        for dag in dags
        if dag.dag_id.startswith("sqlite_sakila_ingestion_split")
    ]
    assert split == [
        "sqlite_sakila_ingestion_split.film_actor",
        "sqlite_sakila_ingestion_split.actor",
    ]
    assert all(namespace[dag_id].schedule == "@daily" for dag_id in split)
    assert list(namespace[split[1]].task_group.children) == [
        "DataIngestionMovement_actor"
    ]
