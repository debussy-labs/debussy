"""MergeTableOperator and DropTableOperator: rdbms.merge and rdbms.drop_table
on Airflow."""

import json
import sqlite3

import pytest

pytest.importorskip("airflow")
pytest.importorskip("airflow.providers.sqlite")

from debussy.orchestrator.airflow.operators.staging import (  # noqa: E402
    DropTableOperator,
    MergeTableOperator,
)


@pytest.fixture
def database(tmp_path, monkeypatch):
    path = tmp_path / "dest.db"
    monkeypatch.setenv(
        "AIRFLOW_CONN_DEST_DB", json.dumps({"conn_type": "sqlite", "host": str(path)})
    )
    with sqlite3.connect(path) as connection:
        connection.executescript(
            "CREATE TABLE stage (id INTEGER, name TEXT);"
            "INSERT INTO stage VALUES (1, 'new'), (2, 'two');"
            "CREATE TABLE dest (id INTEGER PRIMARY KEY, name TEXT);"
            "INSERT INTO dest VALUES (1, 'old');"
        )
    return path


def test_merge_with_the_provider_hook_then_drop(database):
    merge = MergeTableOperator(
        task_id="merge",
        source_table="stage",
        table_name="dest",
        connection="dest_db",
        rdbms_type="sqlite",
    )
    assert merge.execute({}) == 2
    drop = DropTableOperator(
        task_id="drop", table_name="stage", connection="dest_db", rdbms_type="sqlite"
    )
    assert drop.execute({}) == "stage"
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT * FROM dest ORDER BY id").fetchall() == [
            (1, "new"),
            (2, "two"),
        ]
        tables = connection.execute("SELECT name FROM sqlite_master").fetchall()
    assert tables == [("dest",)]


def test_a_secret_uri_and_a_sqlite_schema(database, monkeypatch, tmp_path):
    schema_file = database.with_name("retl.db")
    with sqlite3.connect(schema_file) as connection:
        connection.executescript(
            "CREATE TABLE stage (id INTEGER, name TEXT);"
            "INSERT INTO stage VALUES (5, 'five');"
        )
    monkeypatch.setenv("DEST", json.dumps({"type": "sqlite", "path": str(database)}))
    merge = MergeTableOperator(
        task_id="merge",
        source_table="retl.stage",
        table_name="retl.dest",
        connection="env:DEST",
        rdbms_type="sqlite",
    )
    assert merge.execute({}) == 1
    with sqlite3.connect(schema_file) as connection:
        assert connection.execute("SELECT * FROM dest").fetchall() == [(5, "five")]
