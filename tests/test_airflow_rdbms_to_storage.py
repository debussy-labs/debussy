"""RdbmsToStorageOperator: rdbms.to_storage on Airflow, with provider hooks."""

import json
import os
import sqlite3

import pytest

pytest.importorskip("airflow")
pytest.importorskip("airflow.providers.sqlite")

import pyarrow.parquet as pq

from debussy.engine.pandas import rdbms
from debussy.orchestrator.airflow.operators.connections import airflow_connection
from debussy.orchestrator.airflow.operators.rdbms import RdbmsToStorageOperator

QUERY = "SELECT * FROM film_actor ORDER BY actor_id"
TYPES = {"last_update": "TIMESTAMP", "actor_id": "INT64"}


@pytest.fixture
def source(tmp_path, monkeypatch):
    path = tmp_path / "sakila.db"
    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE TABLE film_actor"
            " (actor_id INT, film_id INT, last_update TEXT, photo BLOB)"
        )
        connection.executemany(
            "INSERT INTO film_actor VALUES (?, ?, ?, ?)",
            [
                (1, 10, "2006-02-15 04:05:03", b"\x00\xfe"),
                (2, None, "2006-02-15 10:00:00", None),
            ],
        )
    monkeypatch.setenv(
        "AIRFLOW_CONN_SAKILA", json.dumps({"conn_type": "sqlite", "host": str(path)})
    )
    monkeypatch.setenv("SAKILA_SECRET", json.dumps({"path": str(path)}))
    return path


def operator(output, connection="sakila"):
    return RdbmsToStorageOperator(
        task_id="extract",
        source_type="sqlite",
        connection=connection,
        database="sakila",
        query=QUERY,
        output_uri=str(output),
        column_types=TYPES,
    )


def local_result(tmp_path):
    result = rdbms.rdbms_to_storage(
        source_type="sqlite",
        connection="env:SAKILA_SECRET",
        database="sakila",
        query=QUERY,
        output_uri=str(tmp_path / "local"),
        column_types=TYPES,
    )
    return pq.read_table(result["path"])


def test_the_hook_reads_and_the_file_matches_the_local_engine(source, tmp_path):
    result = operator(tmp_path / "airflow").execute({})
    assert result == {
        "rows": 2,
        "path": str(tmp_path / "airflow/part-00000.parquet"),
    }
    table = pq.read_table(result["path"])
    assert table.to_pydict() == local_result(tmp_path).to_pydict()
    assert table.schema == local_result(tmp_path).schema
    # An integer column with a null stays an integer, in the hash key too.
    assert table.to_pydict()["film_id"] == [10, None]
    assert table.to_pydict()["photo"] == [b"\x00\xfe", None]


def test_a_secret_uri_becomes_a_connection_for_the_task(source, tmp_path):
    before = {k for k in os.environ if k.startswith("AIRFLOW_CONN_")}
    result = operator(tmp_path / "out", connection="env:SAKILA_SECRET").execute({})
    assert result["rows"] == 2
    assert {k for k in os.environ if k.startswith("AIRFLOW_CONN_")} == before


def test_without_the_provider_it_reads_with_sqlalchemy(
    source, tmp_path, monkeypatch, capsys
):
    from airflow.sdk.definitions.connection import Connection
    from airflow.sdk.exceptions import AirflowException

    def no_hook(self):
        raise AirflowException(f'Unknown hook type "{self.conn_type}"')

    monkeypatch.setattr(Connection, "get_hook", no_hook)
    for connection in ("sakila", "env:SAKILA_SECRET"):
        result = operator(tmp_path / connection.replace(":", "_"), connection)
        table = pq.read_table(result.execute({})["path"])
        assert table.to_pydict() == local_result(tmp_path).to_pydict()
    assert "apache-airflow-providers-sqlite is not installed" in capsys.readouterr().out


def test_cloud_storage_files_are_replaced_with_the_google_provider(
    source, tmp_path, monkeypatch
):
    gcs = pytest.importorskip("airflow.providers.google.cloud.hooks.gcs")
    calls = []
    monkeypatch.setattr(
        gcs.GCSHook,
        "__init__",
        lambda self, gcp_conn_id: calls.append(("conn", gcp_conn_id)),
    )
    monkeypatch.setattr(
        gcs.GCSHook,
        "list",
        lambda self, bucket, prefix: (
            calls.append(("list", bucket, prefix)) or [f"{prefix}old.parquet"]
        ),
    )
    monkeypatch.setattr(
        gcs.GCSHook, "delete", lambda self, bucket, name: calls.append(("delete", name))
    )
    monkeypatch.setattr(
        gcs.GCSHook,
        "upload",
        lambda self, bucket, name, data, mime_type: calls.append(
            ("upload", bucket, name, data[:4])
        ),
    )
    task = operator("gs://raw-vault/sakila/film_actor/")
    task.storage_conn_id = "gcp"
    result = task.execute({})
    assert result["path"] == "gs://raw-vault/sakila/film_actor/part-00000.parquet"
    assert calls == [
        ("conn", "gcp"),
        ("list", "raw-vault", "sakila/film_actor/"),
        ("delete", "sakila/film_actor/old.parquet"),
        ("upload", "raw-vault", "sakila/film_actor/part-00000.parquet", b"PAR1"),
    ]


@pytest.mark.parametrize(
    ("source_type", "settings", "expected"),
    [
        (
            "mysql",
            {"host": "db", "port": "3306", "user": "u", "password": "p"},
            {
                "conn_type": "mysql",
                "host": "db",
                "port": 3306,
                "login": "u",
                "password": "p",
                "schema": "sakila",
            },
        ),
        (
            "postgresql",
            {"url": "postgresql+psycopg://u:p@db:5432/shop"},
            {
                "conn_type": "postgres",
                "host": "db",
                "port": 5432,
                "login": "u",
                "password": "p",
                "schema": "shop",
            },
        ),
        ("sqlite", {"path": "a.db"}, {"conn_type": "sqlite", "host": "a.db"}),
        ("mysql", {"type": "sqlserver", "host": "h"}, None),
    ],
)
def test_secrets_map_to_airflow_connections(source_type, settings, expected):
    connection = airflow_connection(source_type, settings, "sakila")
    if expected is None:
        assert connection["conn_type"] == "mssql"
    else:
        assert connection == expected


def test_unknown_database_types_are_an_error():
    with pytest.raises(ValueError, match="Unsupported database type 'nosuchdb'"):
        airflow_connection("nosuchdb", {}, "x")


def test_unknown_file_formats_fail_when_the_dag_is_parsed():
    with pytest.raises(ValueError, match="Unsupported file format 'avro'"):
        RdbmsToStorageOperator(
            task_id="extract",
            source_type="sqlite",
            connection="sakila",
            database="sakila",
            query=QUERY,
            output_uri="gs://bucket/prefix",
            file_format="avro",
        )


def test_ingres_reads_without_a_hook(source, tmp_path, monkeypatch):
    """No Airflow provider has an Ingres hook: the operator reads as local
    runs do, with the Airflow connection's fields and extra, or a secret."""
    from debussy.provider.platform.actian import connection as actian

    seen = []

    def connect(settings, database):
        seen.append(settings)
        return sqlite3.connect(source)

    monkeypatch.setattr(actian, "connect", connect)
    monkeypatch.setenv(
        "AIRFLOW_CONN_INGRES",
        json.dumps(
            {
                "conn_type": "generic",
                "host": "h",
                "login": "u",
                "schema": "db",
                "extra": {
                    "driver": "jdbc",
                    "jdbc_port": 1234,
                    "read_only": False,  # SQLite stands in: no SET SESSION
                },
            }
        ),
    )
    monkeypatch.setenv(
        "INGRES_SECRET",
        json.dumps({"host": "h2", "driver": "jdbc", "read_only": False}),
    )
    for connection in ("ingres", "env:INGRES_SECRET"):
        task = operator(tmp_path / connection.replace(":", "_"), connection)
        task.source_type = "ingres"
        table = pq.read_table(task.execute({})["path"])
        assert table.to_pydict() == local_result(tmp_path).to_pydict()
    assert seen[0] == {
        "type": "generic",
        "host": "h",
        "user": "u",
        "database": "db",
        "driver": "jdbc",
        "jdbc_port": 1234,
        "read_only": False,
    }
    assert seen[1] == {"host": "h2", "driver": "jdbc", "read_only": False}
