"""StorageToRdbmsOperator: storage.to_rdbms on Airflow, with provider hooks."""

import json
import sqlite3
from decimal import Decimal
from unittest.mock import Mock

import pytest

pytest.importorskip("airflow")
pytest.importorskip("airflow.providers.sqlite")

from debussy.orchestrator.airflow.operators.rdbms import StorageToRdbmsOperator

CSV = 'id,name\n1,"O\'Brien, Pat"\n2,\n'


@pytest.fixture
def destination(tmp_path, monkeypatch):
    path = tmp_path / "dest.db"
    monkeypatch.setenv(
        "AIRFLOW_CONN_DEST_DB", json.dumps({"conn_type": "sqlite", "host": str(path)})
    )
    csv = tmp_path / "data.csv"
    csv.write_text(CSV)
    return path, csv


def operator(csv, connection="dest_db", table="scores"):
    return StorageToRdbmsOperator(
        task_id="load",
        storage_file_uri=str(csv),
        table_name=table,
        connection=connection,
    )


def rows(path):
    with sqlite3.connect(path) as connection:
        return connection.execute("SELECT * FROM scores ORDER BY 1").fetchall()


def test_rows_replace_by_primary_key_with_the_connection_hook(destination):
    path, csv = destination
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE scores (id INTEGER PRIMARY KEY, name TEXT)")
        connection.execute("INSERT INTO scores VALUES (1, 'old'), (9, 'kept')")
    assert operator(csv).execute({}) == 2
    assert rows(path) == [(1, "O'Brien, Pat"), (2, None), (9, "kept")]
    operator(csv).execute({})
    assert len(rows(path)) == 3


def test_a_table_without_a_key_gets_inserts(destination):
    path, csv = destination
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE scores (id INT, name TEXT)")
    operator(csv).execute({})
    operator(csv).execute({})
    assert len(rows(path)) == 4


def test_a_missing_table_is_created(destination):
    path, csv = destination
    operator(csv).execute({})
    assert rows(path) == [(1, "O'Brien, Pat"), (2, None)]


def test_a_sqlite_schema_is_an_attached_file_on_airflow_too(destination, capsys):
    path, csv = destination
    assert operator(csv, table="reverse_etl.scores").execute({}) == 2
    assert rows(path.parent / "reverse_etl.db") == [(1, "O'Brien, Pat"), (2, None)]
    assert "is not installed" not in capsys.readouterr().out  # no warning


def test_a_secret_uri_becomes_a_connection_for_the_task(destination, monkeypatch):
    import os

    path, csv = destination
    monkeypatch.setenv("DEST_SECRET", json.dumps({"type": "sqlite", "path": str(path)}))
    before = {k for k in os.environ if k.startswith("AIRFLOW_CONN_")}
    operator(csv, connection="env:DEST_SECRET").execute({})
    assert rows(path) == [(1, "O'Brien, Pat"), (2, None)]
    # The temporary connection is gone after the task.
    assert {k for k in os.environ if k.startswith("AIRFLOW_CONN_")} == before


def test_an_empty_file_loads_nothing(destination):
    path, csv = destination
    csv.write_text("id,name\n")
    assert operator(csv).execute({}) == 0
    assert not path.exists()


def test_cloud_storage_files_are_listed_and_read_with_the_google_provider(
    destination, monkeypatch
):
    gcs = pytest.importorskip("airflow.providers.google.cloud.hooks.gcs")
    path, csv = destination
    calls = []
    parts = {"a/data-000.csv": CSV, "a/data-001.csv": "id,name\n7,seven\n"}

    def list_(self, bucket_name, match_glob=None):
        calls.append(("list", self.gcp_conn_id, bucket_name, match_glob))
        return list(parts)

    def download(self, bucket_name, object_name, filename=None):
        calls.append(("download", self.gcp_conn_id, bucket_name, object_name))
        with open(filename, "w") as file:
            file.write(parts[object_name])

    monkeypatch.setattr(
        gcs.GCSHook,
        "__init__",
        lambda self, gcp_conn_id: setattr(self, "gcp_conn_id", gcp_conn_id),
    )
    monkeypatch.setattr(gcs.GCSHook, "list", list_)
    monkeypatch.setattr(gcs.GCSHook, "download", download)
    task = StorageToRdbmsOperator(
        task_id="load",
        storage_file_uri="gs://retl/a/data-*.csv",
        table_name="scores",
        connection="dest_db",
        storage_conn_id="gcp",
    )
    assert task.execute({}) == 3
    assert calls == [
        ("list", "gcp", "retl", "a/data-*.csv"),
        ("download", "gcp", "retl", "a/data-000.csv"),
        ("download", "gcp", "retl", "a/data-001.csv"),
    ]
    assert len(rows(path)) == 3


def test_files_load_in_batches_with_a_commit_each(destination, monkeypatch):
    from airflow.providers.common.sql.hooks.sql import DbApiHook

    path, csv = destination
    csv.with_name("data-2.csv").write_text("id,name\n7,seven\n8,\n")
    csv.rename(csv.with_name("data-1.csv"))
    batches = []
    insert_rows = DbApiHook.insert_rows

    def spy(self, table, rows, *args, **kwargs):
        batches.append(len(rows))
        return insert_rows(self, table, rows, *args, **kwargs)

    monkeypatch.setattr(DbApiHook, "insert_rows", spy)
    task = StorageToRdbmsOperator(
        task_id="load",
        storage_file_uri=str(csv.with_name("data-*.csv")),
        table_name="scores",
        connection="dest_db",
        batch_size=1,
    )
    assert task.execute({}) == 4
    # The first batch creates the table; each later one is its own insert.
    assert batches == [1, 1, 1]
    assert len(rows(path)) == 4


def test_no_matching_files_load_nothing(destination):
    path, csv = destination
    task = StorageToRdbmsOperator(
        task_id="load",
        storage_file_uri=str(csv.with_name("missing-*.csv")),
        table_name="scores",
        connection="dest_db",
    )
    assert task.execute({}) == 0
    assert not path.exists() or not rows_or_none(path)


def rows_or_none(path):
    try:
        return rows(path)
    except sqlite3.OperationalError:
        return None


def test_batch_size_must_be_positive():
    with pytest.raises(ValueError, match="batch_size"):
        StorageToRdbmsOperator(
            task_id="load",
            storage_file_uri="x.csv",
            table_name="scores",
            connection="dest_db",
            batch_size=0,
        )


def test_bigquery_timestamps_load_as_datetimes(destination):
    path, csv = destination
    csv.write_text("id,name\n1,2026-12-04 15:42:37.709085 UTC\n")
    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE TABLE scores (id INTEGER PRIMARY KEY, name TIMESTAMP)"
        )
    operator(csv).execute({})
    # The hook binds a datetime, which SqliteHook writes in ISO format.
    assert rows(path) == [(1, "2026-12-04T15:42:37.709085")]


def test_sql_server_hook_receives_decimals_without_exponents(monkeypatch):
    import pandas as pd

    task = operator("amounts.parquet")
    monkeypatch.setattr(task, "_table_exists", lambda hook: True)
    monkeypatch.setattr(task, "_primary_keys", lambda hook: ["id"])
    frame = pd.DataFrame(
        {
            "id": [1, 2, 3, 4],
            "total": [Decimal("0E-9"), Decimal("-1E-9"), Decimal("1.2300"), None],
            "label": ["0E-9", "small", "scaled", "missing"],
        }
    )
    hook = Mock(conn_type="mssql")

    assert task.write(hook, [frame]) == 4
    assert hook.insert_rows.call_args.args[1] == [
        (1, "0.000000000", "0E-9"),
        (2, "-0.000000001", "small"),
        (3, "1.2300", "scaled"),
        (4, None, "missing"),
    ]

    other = Mock(conn_type="postgres")
    task.write(other, [frame])
    assert isinstance(other.insert_rows.call_args.args[1][0][1], Decimal)


def test_parquet_files_load_with_their_types(destination):
    import pyarrow as pa
    import pyarrow.parquet as pq

    path, csv = destination
    parquet = csv.with_suffix(".parquet")
    pq.write_table(pa.table({"id": [1, 2], "name": ["", None]}), parquet)
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE scores (id INTEGER PRIMARY KEY, name TEXT)")
    StorageToRdbmsOperator(
        task_id="load",
        storage_file_uri=str(parquet),
        table_name="scores",
        connection="dest_db",
        file_format="parquet",
    ).execute({})
    assert rows(path) == [(1, ""), (2, None)]


def test_without_the_provider_it_writes_with_sqlalchemy(
    destination, monkeypatch, capsys
):
    from airflow.sdk.definitions.connection import Connection
    from airflow.sdk.exceptions import AirflowException

    path, csv = destination

    def no_hook(self):
        raise AirflowException(f'Unknown hook type "{self.conn_type}"')

    monkeypatch.setattr(Connection, "get_hook", no_hook)
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE scores (id INTEGER PRIMARY KEY, name TEXT)")
        connection.execute("INSERT INTO scores VALUES (1, 'old')")
    assert operator(csv).execute({}) == 2
    assert rows(path) == [(1, "O'Brien, Pat"), (2, None)]
    assert "apache-airflow-providers-sqlite is not installed" in capsys.readouterr().out


def test_other_hook_errors_are_raised(destination, monkeypatch):
    from airflow.sdk.definitions.connection import Connection
    from airflow.sdk.exceptions import AirflowException

    _, csv = destination

    def broken(self):
        raise AirflowException("something else")

    monkeypatch.setattr(Connection, "get_hook", broken)
    with pytest.raises(AirflowException, match="something else"):
        operator(csv).execute({})
