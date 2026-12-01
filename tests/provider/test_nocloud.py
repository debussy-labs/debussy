"""Running pipelines with no cloud (debussy.provider.nocloud): a local
directory for Cloud Storage and DuckDB for BigQuery."""

import json
import sqlite3
from pathlib import Path

import pytest

from debussy.cli import main
from debussy.orchestrator.local import actions
from debussy.provider import nocloud
from debussy.provider.gcp import bigquery
from debussy.provider.nocloud import warehouse

duckdb = pytest.importorskip("duckdb")

REPO_ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = REPO_ROOT / "examples/data_ingestion/sqlite_sakila_ingestion"

SCHEMA = {
    "fields": [
        {"name": "id", "type": "INT64", "description": "ignored"},
        {"name": "ts", "type": "TIMESTAMP"},
        {"name": "tags", "type": "STRING", "mode": "REPEATED"},
    ]
}
PARTITIONED = {"schema": SCHEMA, "timePartitioning": {"type": "DAY", "field": "ts"}}


@pytest.fixture
def lake(tmp_path, monkeypatch):
    monkeypatch.setenv(nocloud.STORAGE_ROOT_VARIABLE, str(tmp_path / "lake"))
    monkeypatch.setenv(nocloud.WAREHOUSE_VARIABLE, str(tmp_path / "dw.duckdb"))
    return tmp_path


def query(sql):
    with warehouse.connect() as connection:
        return connection.execute(sql).fetchall()


def write_parquet(root, relative, rows):
    import pandas as pd

    path = root / "lake" / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_parquet(path, index=False)


def test_settings(lake, monkeypatch):
    assert nocloud.local_uri("gs://b/x/y") == str(lake / "lake/b/x/y")
    assert nocloud.local_uri("/data/x") == "/data/x"
    monkeypatch.delenv(nocloud.STORAGE_ROOT_VARIABLE)
    assert nocloud.local_uri("gs://b/x") == "gs://b/x"
    assert nocloud.warehouse_path() == lake / "dw.duckdb"


def test_column_types():
    assert warehouse.column_type({"name": "a", "type": "NUMERIC"}) == "DECIMAL(38, 9)"
    assert warehouse.column_type({"type": "INT64", "mode": "REPEATED"}) == "BIGINT[]"
    record = {
        "type": "RECORD",
        "fields": [{"name": "x", "type": "STRING"}, {"name": "y", "type": "DATE"}],
    }
    assert warehouse.column_type(record) == 'STRUCT("x" VARCHAR, "y" DATE)'
    with pytest.raises(ValueError, match="Unsupported BigQuery type RANGE"):
        warehouse.column_type({"type": "RANGE"})


def test_create_and_update_tables(lake):
    assert warehouse.create_table("raw", "t", "proj", PARTITIONED) == "raw.t"
    assert warehouse.create_table("raw", "t", "proj", PARTITIONED) == "raw.t"  # kept
    with pytest.raises(ValueError, match="already exists"):
        warehouse.create_table("raw", "t", table_resource=PARTITIONED, if_exists="fail")

    extra = {"name": "note", "type": "STRING"}
    resource = {"schema": {"fields": SCHEMA["fields"] + [extra]}}
    warehouse.update_table("raw", "t", resource)

    columns = query(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_name = 't' ORDER BY ordinal_position"
    )
    assert columns == [
        ("id", "BIGINT"),
        ("ts", "TIMESTAMP WITH TIME ZONE"),
        ("tags", "VARCHAR[]"),
        ("note", "VARCHAR"),
    ]
    with pytest.raises(ValueError, match="raw.missing does not exist"):
        warehouse.update_table("raw", "missing", resource)


def test_the_bigquery_actions_use_the_warehouse_when_set(lake, monkeypatch):
    create_table = actions.resolve("bigquery.create_table")
    assert create_table(dataset_id="raw", table_id="t", table_resource=PARTITIONED)
    assert query("SELECT count(*) FROM raw.t") == [(0,)]

    calls = []
    monkeypatch.setattr(bigquery, "create_table", lambda **params: calls.append(params))
    monkeypatch.delenv(nocloud.WAREHOUSE_VARIABLE)
    create_table(dataset_id="raw", table_id="t")
    assert calls == [{"dataset_id": "raw", "table_id": "t"}]


def load_config(table_id, uri, disposition="WRITE_TRUNCATE", **extra):
    return {
        "load": {
            "destinationTable": {
                "projectId": "p",
                "datasetId": "raw",
                "tableId": table_id,
            },
            "sourceUris": [uri],
            "sourceFormat": "PARQUET",
            "writeDisposition": disposition,
            "hivePartitioningOptions": {"mode": "AUTO"},
            **extra,
        }
    }


def test_load_replaces_a_partition(lake):
    warehouse.create_table("raw", "t", table_resource=PARTITIONED)
    write_parquet(lake, "b/t/ts=2006-02-15 00:00:00/part.parquet", {"id": [1, 2]})
    write_parquet(lake, "b/t/ts=2006-02-16 00:00:00/part.parquet", {"id": [3]})

    assert (
        warehouse.insert_job(load_config("t$20060215", "gs://b/t/ts=2006-02-15*/*"))
        == "2"
    )
    assert (
        warehouse.insert_job(load_config("t$20060216", "gs://b/t/ts=2006-02-16*/*"))
        == "1"
    )
    # Loading a partition again replaces it, and leaves the others.
    assert (
        warehouse.insert_job(load_config("t$20060215", "gs://b/t/ts=2006-02-15*/*"))
        == "2"
    )

    rows = query("SELECT id, strftime(ts, '%Y-%m-%d') FROM raw.t ORDER BY id")
    assert rows == [(1, "2006-02-15"), (2, "2006-02-15"), (3, "2006-02-16")]

    with pytest.raises(ValueError, match="Invalid DAY partition '2006021'"):
        warehouse.insert_job(load_config("t$2006021", "gs://b/t/*/*"))


def test_load_dispositions(lake):
    write_parquet(lake, "b/u/part.parquet", {"id": [1], "extra": ["x"]})
    uri = "gs://b/u/*.parquet"
    no_hive = {"schema": {"fields": [{"name": "id", "type": "INT64"}]}}

    # CREATE_IF_NEEDED creates the table from the load schema; columns the
    # table does not have are left out.
    warehouse.insert_job(load_config("u", uri, "WRITE_APPEND", **no_hive))
    warehouse.insert_job(load_config("u", uri, "WRITE_APPEND", **no_hive))
    assert query("SELECT id FROM raw.u") == [(1,), (1,)]
    warehouse.insert_job(load_config("u", uri, "WRITE_TRUNCATE"))
    assert query("SELECT id FROM raw.u") == [(1,)]
    with pytest.raises(ValueError, match="raw.u is not empty"):
        warehouse.insert_job(load_config("u", uri, "WRITE_EMPTY"))
    with pytest.raises(ValueError, match="has no time partitioning"):
        warehouse.insert_job(load_config("u$20060215", uri))
    with pytest.raises(ValueError, match="raw.v does not exist"):
        warehouse.insert_job(load_config("v", uri, createDisposition="CREATE_NEVER"))
    assert warehouse.insert_job(load_config("u", "gs://b/none/*.parquet")) == "0"


def test_only_parquet_load_jobs(lake):
    with pytest.raises(NotImplementedError, match="load jobs only"):
        warehouse.insert_job({"query": {"query": "SELECT 1"}})
    with pytest.raises(NotImplementedError, match="PARQUET files only"):
        warehouse.insert_job({"load": {"sourceFormat": "CSV", "destinationTable": {}}})


def test_gcs_uris_need_a_storage_root(lake, monkeypatch):
    monkeypatch.delenv(nocloud.STORAGE_ROOT_VARIABLE)
    with pytest.raises(ValueError, match="set DEBUSSY__NOCLOUD__STORAGE_ROOT"):
        warehouse.insert_job(load_config("t", "gs://b/t/*"))


def test_run_the_sqlite_example_with_no_cloud(tmp_path, monkeypatch, capsys):
    """The no-cloud slice: SQLite -> Parquet files -> DuckDB, with the CLI."""
    database = tmp_path / "sakila.db"
    with sqlite3.connect(database) as connection:
        connection.executescript((EXAMPLE / "sakila.sql").read_text())
    monkeypatch.setenv("SQLITE_SAKILA_CONNECTION", json.dumps({"path": str(database)}))
    for variable in (nocloud.STORAGE_ROOT_VARIABLE, nocloud.WAREHOUSE_VARIABLE):
        # Recorded so the values the CLI sets are removed after the test.
        monkeypatch.setenv(variable, "")
        monkeypatch.delenv(variable)
    monkeypatch.chdir(tmp_path)
    args = [
        "run",
        str(EXAMPLE / "composition.yaml"),
        "--root",
        str(REPO_ROOT),
        "--logical-date",
        "2006-02-15",
        "--data-interval-end",
        "2006-02-16",
        "--storage-root",
        "lake",
        "--warehouse",
        "dw.duckdb",
        "-q",
    ]

    for _ in range(2):  # a rerun replaces the partition
        assert main(args) == 0, capsys.readouterr()

    files = sorted((tmp_path / "lake").rglob("*.parquet"))
    assert files
    assert "_ts_window_start=2006-02-15 00:00:00" in str(files[0])
    connection = duckdb.connect(str(tmp_path / "dw.duckdb"))
    connection.execute("SET TimeZone = 'UTC'")
    rows = connection.execute(
        "SELECT actor_id, film_id, strftime(_ts_window_start, '%Y-%m-%d'), "
        "_load_flag, length(_hash_key) FROM raw.sqlite_sakila_film_actor "
        "ORDER BY actor_id, film_id"
    ).fetchall()
    assert rows == [
        (1, 1, "2006-02-15", "incr", 32),
        (1, 23, "2006-02-15", "incr", 32),
        (2, 3, "2006-02-15", "incr", 32),
        (2, 31, "2006-02-15", "incr", 32),
        (3, 17, "2006-02-15", "incr", 32),
    ]
