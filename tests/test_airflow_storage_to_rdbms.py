"""StorageToRdbmsOperator: storage.to_rdbms on Airflow, with provider hooks."""

import json
import sqlite3

import pytest

pytest.importorskip("airflow")
pytest.importorskip("airflow.providers.sqlite")

from debussy.orchestrator.airflow.operators.rdbms import StorageToRdbmsOperator  # noqa: E402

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


def test_cloud_storage_files_are_read_with_the_google_provider(
    destination, monkeypatch
):
    gcs = pytest.importorskip("airflow.providers.google.cloud.hooks.gcs")
    path, csv = destination
    calls = []

    def download(self, bucket_name, object_name):
        calls.append((self.gcp_conn_id, bucket_name, object_name))
        return CSV.encode()

    monkeypatch.setattr(
        gcs.GCSHook,
        "__init__",
        lambda self, gcp_conn_id: setattr(self, "gcp_conn_id", gcp_conn_id),
    )
    monkeypatch.setattr(gcs.GCSHook, "download", download)
    task = StorageToRdbmsOperator(
        task_id="load",
        storage_file_uri="gs://retl/a/data.csv",
        table_name="scores",
        connection="dest_db",
        gcp_conn_id="gcp",
    )
    task.execute({})
    assert calls == [("gcp", "retl", "a/data.csv")]
    assert len(rows(path)) == 2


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
