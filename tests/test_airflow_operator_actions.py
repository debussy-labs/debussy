"""The Airflow orchestrator's named actions build the operators motifs need."""

import datetime as dt

import inject
import pytest

pytest.importorskip("airflow")

from airflow.sdk import DAG, TaskGroup

from debussy.core.config.composition import ConfigComposition
from debussy.core.contracts.tasks import TaskSpec
from debussy.core.contracts.workflow import PWorkflowService
from debussy.core.model.motif import MotifBase
from debussy.orchestrator.airflow.dag.service import AirflowService
from debussy.orchestrator.airflow.tasks.actions import (
    OPERATOR_ACTIONS,
    _import,
)
from debussy.orchestrator.airflow.tasks.build import actions, build_task
from debussy.pipeline.data_ingestion.motif.create_external_table import (
    CreateExternalTableMotif,
)
from debussy.pipeline.data_ingestion.motif.create_update_table import (
    CreateTableMotif,
)
from debussy.pipeline.data_ingestion.motif.export_table import (
    SparkExportRdbmsTableToStorageMotif,
)
from debussy.pipeline.data_ingestion.motif.load_table import (
    LoadStorageToTableMotif,
)
from debussy.pipeline.data_transformation.motif import (
    DbtRunMotif,
)
from debussy.pipeline.reverse_etl.motif.storage_to_rdbms import (
    StorageToRdbmsQueryMotif,
)
from debussy.pipeline.reverse_etl.motif.storage_to_storage import (
    StorageToStorageMotif,
)
from debussy.pipeline.reverse_etl.motif.warehouse_extract import (
    WarehouseExtractMotif,
)
from debussy.pipeline.reverse_etl.motif.warehouse_query import (
    WarehouseQueryMotif,
)

TASK_MOTIFS = [
    WarehouseQueryMotif,
    WarehouseExtractMotif,
    LoadStorageToTableMotif,
    CreateExternalTableMotif,
    CreateTableMotif,
    DbtRunMotif,
    StorageToRdbmsQueryMotif,
    StorageToStorageMotif,
    SparkExportRdbmsTableToStorageMotif,
]


def _all_operator_actions():
    from debussy.orchestrator.airflow.integrations.gcp import (
        OPERATOR_ACTIONS as GCP_ACTIONS,
    )

    return {**OPERATOR_ACTIONS, **GCP_ACTIONS}


ALL_OPERATOR_ACTIONS = _all_operator_actions()


@pytest.mark.parametrize("name", sorted(ALL_OPERATOR_ACTIONS))
def test_every_action_is_registered_and_importable(name):
    assert name in actions
    assert isinstance(_import(ALL_OPERATOR_ACTIONS[name]), type)


@pytest.fixture
def injected():
    def bindings(binder):
        binder.bind(PWorkflowService, AirflowService())
        binder.bind(ConfigComposition, object())

    inject.clear_and_configure(bindings)
    yield
    inject.clear()


def test_create_external_table_builds_an_external_bigquery_table(injected, monkeypatch):
    monkeypatch.setenv("DEBUSSY__WAREHOUSE", "bigquery")
    monkeypatch.delenv("DEBUSSY__NOCLOUD__WAREHOUSE", raising=False)
    dag = DAG(dag_id="external", schedule=None, start_date=dt.datetime(2026, 1, 1))
    motif = CreateExternalTableMotif(connection_id="c", name="external")
    motif.setup(
        source_bucket_uri_prefix="gs://raw-vault/sakila/actor",
        destination_project_dataset_table="p.raw_vault.sakila_actor",
    )
    (spec,) = motif.tasks()
    operator = build_task(spec, dag=dag)
    assert type(operator).__name__ == "BigQueryCreateTableOperator"
    assert (operator.project_id, operator.dataset_id, operator.table_id) == (
        "p",
        "raw_vault",
        "sakila_actor",
    )
    assert operator.table_resource["type"] == "EXTERNAL"
    assert operator.table_resource["externalDataConfiguration"]["sourceUris"] == [
        "gs://raw-vault/sakila/actor/*.parquet"
    ]
    assert operator.gcp_conn_id == "c"
    assert operator.if_exists.value == "ignore"


def test_factory_builds_the_operator_with_the_params():
    dag = DAG(dag_id="actions_test", schedule=None, start_date=dt.datetime(2026, 1, 1))
    group = TaskGroup(group_id="Motif", dag=dag)
    spec = TaskSpec(
        name="query",
        action="bigquery.insert_job",
        params={"configuration": {"query": {"query": "select 1"}}, "gcp_conn_id": "c"},
        templated={"configuration"},
        retries=2,
    )
    operator = build_task(spec, dag=dag, task_group=group)
    assert type(operator).__qualname__ == "BigQueryInsertJobOperator"
    assert type(operator).__module__ == "debussy.orchestrator.airflow.integrations.gcp"
    assert operator.task_id == "Motif.query"
    assert operator.configuration == {"query": {"query": "select 1"}}
    assert operator.gcp_conn_id == "c"
    assert operator.retries == 2


@pytest.mark.parametrize("motif", TASK_MOTIFS, ids=lambda m: m.__name__)
def test_migrated_motifs_describe_their_work_with_tasks(motif):
    # They must not fall back to building operators themselves.
    assert motif.build is MotifBase.build
    assert callable(getattr(motif, "tasks", None))


def _dag():
    return DAG(dag_id="begin_test", schedule=None, start_date=dt.datetime(2026, 1, 1))


def test_begin_builds_the_start_operator():
    from debussy.orchestrator.airflow.operators.lifecycle import StartOperator

    spec = TaskSpec(name="begin_film", action="debussy.begin", params={"phase": "film"})
    operator = build_task(spec, dag=_dag())
    assert isinstance(operator, StartOperator)
    assert operator.task_id == "begin_film"


def test_begin_task_name_must_match_the_phase():
    spec = TaskSpec(name="start", action="debussy.begin", params={"phase": "film"})
    with pytest.raises(ValueError, match="begin_film"):
        build_task(spec, dag=_dag())


def test_warehouse_actions_build_the_bigquery_operators(monkeypatch):
    monkeypatch.setenv("DEBUSSY__WAREHOUSE", "bigquery")
    monkeypatch.delenv("DEBUSSY__NOCLOUD__WAREHOUSE", raising=False)
    dag = DAG(
        dag_id="warehouse_test", schedule=None, start_date=dt.datetime(2026, 1, 1)
    )
    spec = TaskSpec(
        name="query",
        action="warehouse.query",
        params={"sql": "select {{ ds }}", "connection_id": "c"},
        templated={"sql"},
    )
    operator = build_task(spec, dag=dag)
    assert type(operator).__qualname__ == "BigQueryInsertJobOperator"
    assert operator.configuration["query"]["query"] == "select {{ ds }}"
    assert operator.gcp_conn_id == "c"


@pytest.mark.parametrize("action", ["create_table", "update_table", "load"])
def test_bigquery_descriptions_are_text_even_in_templated_fields(monkeypatch, action):
    pytest.importorskip("airflow.providers.google.cloud.operators.bigquery")
    monkeypatch.setenv("DEBUSSY__WAREHOUSE", "bigquery")
    monkeypatch.delenv("DEBUSSY__NOCLOUD__WAREHOUSE", raising=False)
    column = {
        "name": "order",
        "type": "ROW",
        "description": "See amounts.sql",
        "fields": [
            {"name": "amount", "type": "BIGINT", "description": "Cents {{ ds }}"}
        ],
    }
    params = {"table": "p.d.t", "columns": [column], "type_system": "iso"}
    if action == "load":
        params["source_uris"] = ["gs://b/{{ ds }}/*.parquet"]
    else:
        params["description"] = "Orders {# note #} {{ ds }}"
    spec = TaskSpec(
        name=action,
        action=f"warehouse.{action}",
        params=params,
        templated={"source_uris"} if action == "load" else set(),
    )
    operator = build_task(spec, dag=_dag())
    operator.render_template_fields({"ds": "2026-01-02"})
    if action == "load":
        resource = operator.configuration["load"]
        assert resource["sourceUris"] == ["gs://b/2026-01-02/*.parquet"]
    else:
        resource = operator.table_resource
        assert resource["description"] == "Orders {# note #} {{ ds }}"
    (field,) = resource["schema"]["fields"]
    assert field["description"] == "See amounts.sql"
    assert field["fields"][0]["description"] == "Cents {{ ds }}"


def test_bigquery_descriptions_stay_strings_with_native_rendering(monkeypatch):
    pytest.importorskip("airflow.providers.google.cloud.operators.bigquery")
    monkeypatch.setenv("DEBUSSY__WAREHOUSE", "bigquery")
    monkeypatch.delenv("DEBUSSY__NOCLOUD__WAREHOUSE", raising=False)
    dag = DAG(dag_id="native", schedule=None, render_template_as_native_obj=True)
    spec = TaskSpec(
        name="create",
        action="warehouse.create_table",
        params={"table": "p.d.t", "description": "123"},
    )
    operator = build_task(spec, dag=dag)
    operator.render_template_fields({})
    assert operator.table_resource["description"] == "123"


def test_warehouse_actions_on_duckdb_run_in_the_task(monkeypatch):
    monkeypatch.delenv("DEBUSSY__NOCLOUD__WAREHOUSE", raising=False)
    monkeypatch.setenv("DEBUSSY__WAREHOUSE", "duckdb")
    dag = DAG(dag_id="duckdb_test", schedule=None, start_date=dt.datetime(2026, 1, 1))
    spec = TaskSpec(
        name="query",
        action="warehouse.query",
        params={"sql": "select {{ ds }}"},
        templated={"sql"},
    )
    operator = build_task(spec, dag=dag)
    assert type(operator).__qualname__ == "DebussyActionOperator"
    assert operator.action == "warehouse.query"
    assert operator.templated_params == {"sql": "select {{ ds }}"}


def test_synthetic_actions_run_in_the_task():
    dag = DAG(dag_id="synthetic", schedule=None, start_date=dt.datetime(2026, 1, 1))
    spec = TaskSpec(
        name="generate",
        action="synthetic.generate",
        params={"seed": 1, "data_interval_start": "{{ data_interval_start }}"},
        templated={"data_interval_start"},
    )
    operator = build_task(spec, dag=dag)
    assert type(operator).__qualname__ == "DebussyActionOperator"
    assert operator.action == "synthetic.generate"
    assert operator.templated_params == {
        "data_interval_start": "{{ data_interval_start }}"
    }


def test_a_column_the_warehouse_has_no_type_for_fails_the_dag_build(monkeypatch):
    monkeypatch.delenv("DEBUSSY__NOCLOUD__WAREHOUSE", raising=False)
    monkeypatch.setenv("DEBUSSY__WAREHOUSE", "actian")
    dag = DAG(dag_id="no_type", schedule=None, start_date=dt.datetime(2026, 1, 1))
    price = {"name": "price", "type": "DECIMAL(76, 38)"}
    spec = TaskSpec(
        name="create",
        action="warehouse.create_table",
        params={"table": "p.d.t", "columns": [price], "type_system": "iso"},
    )
    with pytest.raises(ValueError, match="Column price"):
        build_task(spec, dag=dag)


def test_warehouse_actions_need_a_configured_warehouse(monkeypatch):
    monkeypatch.delenv("DEBUSSY__WAREHOUSE", raising=False)
    monkeypatch.delenv("DEBUSSY__NOCLOUD__WAREHOUSE", raising=False)
    dag = DAG(dag_id="no_warehouse", schedule=None, start_date=dt.datetime(2026, 1, 1))
    spec = TaskSpec(name="query", action="warehouse.query", params={"sql": "select 1"})
    with pytest.raises(ValueError, match="one of: actian, bigquery, duckdb"):
        build_task(spec, dag=dag)


SPARK_PARAMS = {
    "name": "dby{{ ti.xcom_pull(task_ids='spark_id') }}-sakila-actor",
    "project": "p",
    "region": "us-central1",
    "zone": "us-central1-a",
    "connection_id": "c",
    "staging_bucket": "gs://staging/prefix",
    "options": {
        "subnet": "s",
        "machine_type": "n1-standard-2",
        "num_workers": 0,
        "parallelism": 4,
    },
}


def _spark_task(action, runner, **params):
    spec = TaskSpec(
        name=action.replace(".", "_"),
        action=action,
        params={"runner": runner, **SPARK_PARAMS, **params},
        templated={"name"} | ({"args"} & set(params)),
    )
    return build_task(spec, dag=_dag())


def test_spark_actions_on_dataproc_build_the_dataproc_operators():
    start = _spark_task("spark.start", "dataproc")
    assert type(start).__name__ == "DataprocCreateClusterOperator"
    assert start.cluster_name == SPARK_PARAMS["name"]
    assert start.cluster_config["temp_bucket"] == "staging"
    submit = _spark_task(
        "spark.submit", "dataproc", main_file_uri="gs://a/job.py", args=["x"]
    )
    assert type(submit).__name__ == "DataprocSubmitJobOperator"
    assert submit.job["pyspark_job"] == {
        "main_python_file_uri": "gs://a/job.py",
        "args": ["x"],
    }
    assert submit.job["placement"]["cluster_name"] == SPARK_PARAMS["name"]
    stop = _spark_task("spark.stop", "dataproc")
    assert type(stop).__name__ == "DebussyDataprocDeleteClusterOperator"
    assert (stop.project_id, stop.region, stop.gcp_conn_id) == (
        "p",
        "us-central1",
        "c",
    )


def test_spark_submit_on_dataproc_serverless_builds_a_batch():
    submit = _spark_task(
        "spark.submit",
        "dataproc_serverless",
        main_file_uri="gs://a/job.py",
        packages=["org.postgresql:postgresql:42.4.0"],
    )
    assert type(submit).__name__ == "DataprocServerlessSubmitJobOperator"
    assert submit.batch_id == SPARK_PARAMS["name"]
    assert submit.batch["runtime_config"]["properties"] == {
        "spark.jars.packages": "org.postgresql:postgresql:42.4.0"
    }


def test_spark_submit_on_the_local_runner_runs_in_the_task():
    submit = _spark_task("spark.submit", "local", main_file_uri="/tmp/job.py")
    assert type(submit).__qualname__ == "DebussyActionOperator"
    assert submit.action == "spark.submit"
    assert submit.fixed_params["runner"] == "local"
    assert submit.templated_params["name"] == SPARK_PARAMS["name"]


def test_spark_actions_need_a_known_runner():
    with pytest.raises(ValueError, match="Unknown Spark runner 'emr'"):
        _spark_task("spark.submit", "emr", main_file_uri="s3://a/job.py")
