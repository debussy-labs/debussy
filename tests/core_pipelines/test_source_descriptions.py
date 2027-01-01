"""Runtime catalog comments of an RDBMS ingestion."""

import json
import sqlite3
from contextlib import closing

import pytest

from debussy.application.pipelines import build_plan
from debussy.core.contracts.types import NativeColumn
from debussy.interface import cli
from debussy.routing import rdbms, warehouse

COMPOSITION = """\
composition_type: rdbms_ingestion
name: shop
os_env_prefix: SHOP
source: {type: sqlite, name: shop, connection: shop_db}
pipeline: {id: shop, schedule: "@daily", start_date: {year: 2026, month: 1, day: 1}}
movements:
  - name: orders
    extraction_query: SELECT id, amount FROM orders WHERE '{{ ds }}' = '2026-01-01'
    extract_connection_id: local
    raw_table_definition:
      type_system: iso
      fields:
        - {name: id, data_type: BIGINT, description: My key}
        - {name: amount, data_type: BIGINT}
        - {name: _load_flag, data_type: VARCHAR}
        - {name: _hash_key, data_type: VARCHAR}
    data_partitioning:
      storage_partition_schema: _load_flag=full
      destination_partition: ""
"""
ENVIRONMENT = """\
name: test
warehouse: {type: duckdb}
layers:
  raw: {raw_vault_bucket: ./lake/raw, raw_dataset: raw}
  clean: {trusted_dataset: trusted}
  reverse_etl:
    {reverse_etl_bucket: ./lake/retl, reverse_etl_dataset: retl, temp_dataset: temp}
"""


@pytest.fixture
def project(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DEBUSSY__LOCAL__HOME", str(tmp_path / "local"))
    monkeypatch.setenv("DEBUSSY__NOCLOUD__STORAGE_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv(
        "DEBUSSY__NOCLOUD__WAREHOUSE", str(tmp_path / "warehouse.duckdb")
    )
    monkeypatch.delenv("DEBUSSY_ENVIRONMENT_FILE", raising=False)
    monkeypatch.delenv("DEBUSSY__CONNECTION__SHOP_DB", raising=False)
    (tmp_path / "environment.yaml").write_text(ENVIRONMENT)

    def write(mode):
        path = tmp_path / "composition.yaml"
        path.write_text(COMPOSITION + (f"    descriptions: {mode}\n" if mode else ""))
        return str(path)

    return write


@pytest.mark.parametrize("mode", [None, "definition"])
def test_no_catalog_task_by_default(project, mode):
    plan = build_plan(project(mode), None)
    assert not any(task.spec.name == "copy_source_descriptions" for task in plan)


def test_unknown_option_is_an_error(project, capsys):
    assert cli.main(["validate", project("all")]) == 2
    assert "descriptions" in capsys.readouterr().err


def test_runtime_comments_and_definition_override(
    project, tmp_path, monkeypatch, caplog
):
    duckdb = pytest.importorskip("duckdb")
    # Planning reads neither the connection nor the catalog.
    pipeline = project("source")
    plan = build_plan(pipeline, None)
    [task] = [t for t in plan if t.spec.name == "copy_source_descriptions"]
    assert any(name.endswith(".load_raw_vault_to_raw_table") for name in task.upstream)
    db = tmp_path / "shop.db"
    with closing(sqlite3.connect(db)) as con:
        con.executescript(
            "CREATE TABLE orders(id INT, amount INT); INSERT INTO orders VALUES (1, 1099)"
        )
    monkeypatch.setenv("DEBUSSY__CONNECTION__SHOP_DB", json.dumps({"path": str(db)}))
    # SQLite has no catalog comments. Supply only the provider lookups.
    entry = rdbms.find("sqlite")
    queries = []

    def describe(connection, query):
        queries.append(query)
        return [
            NativeColumn("id", "integer", comment="Other key"),
            NativeColumn("AMOUNT", "integer", comment=note),
        ]

    monkeypatch.setattr(entry, "describe", describe)
    monkeypatch.setattr(
        entry, "table_comment", lambda con, table: f"Paid {table}", raising=False
    )
    summary = tmp_path / "summary.json"
    for note in ["In cents", "Updated note"]:
        command = [
            "run",
            pipeline,
            "-q",
            "--logical-date",
            "2026-01-01",
            "--summary",
            str(summary),
        ]
        assert cli.main(command) == 0
        assert note not in summary.read_text()
        assert "Paid orders" not in summary.read_text()
        with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as con:
            assert con.sql(
                "FROM raw.sqlite_shop_orders SELECT id, amount"
            ).fetchall() == [(1, 1099)]
            assert con.sql(
                "SELECT comment FROM duckdb_tables() WHERE table_name = 'sqlite_shop_orders'"
            ).fetchall() == [("Paid orders",)]
            assert con.sql(
                "SELECT comment FROM duckdb_columns() WHERE table_name = 'sqlite_shop_orders' "
                "AND column_name IN ('id', 'amount') ORDER BY column_name"
            ).fetchall() == [(note,), ("My key",)]
        assert note not in caplog.text
    assert (
        queries
        == ["SELECT id, amount FROM orders WHERE '2026-01-01' = '2026-01-01'"] * 2
    )


def test_orchestrated_connection_and_missing_comments(project, monkeypatch):
    from debussy.pipeline.data_ingestion.motif import source_descriptions as motif

    plan = build_plan(project("source"), None)
    [task] = [t for t in plan if t.spec.name == "copy_source_descriptions"]
    reads = []

    def read(name):
        reads.append(name)
        return {"path": ":memory:"}

    monkeypatch.setattr(motif, "connection_reader", lambda kind: read)
    entry = rdbms.find("sqlite")
    monkeypatch.setattr(
        entry,
        "describe",
        lambda con, query: [NativeColumn("amount", "integer", comment=" ")],
    )
    monkeypatch.setattr(
        entry, "table_comment", lambda con, table: "Ignored", raising=False
    )
    updates = []
    monkeypatch.setattr(
        warehouse.implementation("duckdb"),
        "update_table",
        lambda **kw: updates.append(kw),
    )
    target = {**task.spec.params["target"], "description": "Given"}
    task.spec.action(**{**task.spec.params, "target": target})
    assert reads == ["shop_db"]
    assert not updates


@pytest.mark.parametrize("where", ["source", "warehouse"])
def test_failed_description_is_a_warning_without_private_text(
    project, monkeypatch, caplog, where
):
    def denied(*args, **kwargs):
        raise RuntimeError("private text")

    monkeypatch.setenv("DEBUSSY__CONNECTION__SHOP_DB", '{"path":":memory:"}')
    entry = rdbms.find("sqlite")
    monkeypatch.setattr(
        entry, "describe", denied if where == "source" else lambda con, q: []
    )
    monkeypatch.setattr(
        entry, "table_comment", lambda con, table: "Paid orders", raising=False
    )
    monkeypatch.setattr(warehouse.implementation("duckdb"), "update_table", denied)
    [task] = [
        t
        for t in build_plan(project("source"), None)
        if t.spec.name == "copy_source_descriptions"
    ]
    task.spec.action(**task.spec.params)
    assert "Cannot copy source descriptions" in caplog.text
    assert "private text" not in caplog.text


def test_airflow_reads_the_connection_when_the_task_runs(
    project, monkeypatch, tmp_path
):
    pytest.importorskip("airflow")
    duckdb = pytest.importorskip("duckdb")
    from airflow.providers.standard.operators.python import PythonOperator

    from debussy.core.config.loading import load_yaml_pipeline
    from debussy.orchestrator.airflow import connections
    from debussy.orchestrator.airflow.dag.loader import build_dag

    pipeline = project("source")
    config, composition = load_yaml_pipeline(pipeline, tmp_path / "environment.yaml")
    dag = build_dag(config, composition)
    [task] = [t for t in dag.tasks if t.task_id.endswith(".copy_source_descriptions")]
    assert isinstance(task, PythonOperator)
    assert any(
        name.endswith(".load_raw_vault_to_raw_table") for name in task.upstream_task_ids
    )
    # Only the source catalog and Airflow connection are fakes.
    reads = []

    def read(name):
        reads.append(name)
        return {"path": ":memory:"}

    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", dag.dag_id)
    monkeypatch.setattr(connections, "connection_settings", read)
    entry = rdbms.find("sqlite")
    monkeypatch.setattr(
        entry,
        "describe",
        lambda con, query: [NativeColumn("amount", "integer", comment="In cents")],
    )
    monkeypatch.setattr(
        entry, "table_comment", lambda con, table: "Orders {{ ds }}", raising=False
    )
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as con:
        con.execute("CREATE SCHEMA raw")
        con.execute("CREATE TABLE raw.sqlite_shop_orders(id BIGINT, amount BIGINT)")
    context = {"ds": "2026-01-01"}
    task.render_template_fields(context)
    assert (
        task.op_kwargs["query"]
        == "SELECT id, amount FROM orders WHERE '2026-01-01' = '2026-01-01'"
    )
    assert task.execute(context) is None
    assert reads == ["shop_db"]
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as con:
        assert con.sql(
            "SELECT comment FROM duckdb_tables() WHERE table_name = 'sqlite_shop_orders'"
        ).fetchall() == [("Orders {{ ds }}",)]
        assert con.sql(
            "SELECT comment FROM duckdb_columns() WHERE table_name = 'sqlite_shop_orders' AND column_name='amount'"
        ).fetchall() == [("In cents",)]
