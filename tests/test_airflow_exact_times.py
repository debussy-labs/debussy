"""RdbmsToStorageOperator reads times finer than microseconds as local runs do.

It is apart from ``test_airflow_rdbms_to_storage.py``, which needs the SQLite provider.
"""

import sqlite3
from contextlib import nullcontext
from types import SimpleNamespace

import pytest

pytest.importorskip("airflow")

from debussy.orchestrator.airflow import connections
from debussy.orchestrator.airflow.operators.rdbms import RdbmsToStorageOperator
from debussy.routing import rdbms as rdbms_routing

EXACT = "2024-01-31 12:00:00.1234567"


@pytest.mark.parametrize("has_hook", [True, False])
def test_the_operator_asks_the_database_for_the_declared_columns(
    has_hook, tmp_path, monkeypatch
):
    asked = []

    def exact_times(execute, query, columns):
        asked.append(columns)
        return f"SELECT '{EXACT}' AS at"

    entry = SimpleNamespace(
        exact_times=exact_times,
        DRIVER="sqlite",
        IS_FILE=True,
        READ_ONLY_SESSION="PRAGMA query_only = ON",
    )
    monkeypatch.setattr(rdbms_routing, "find", lambda name: entry)
    path = str(tmp_path / "source.db")
    hook = SimpleNamespace(get_conn=lambda: sqlite3.connect(path))
    monkeypatch.setattr(
        connections,
        "airflow_conn_id",
        lambda *args: nullcontext(("source", {"path": path})),
    )
    monkeypatch.setattr(
        connections, "database_hook", lambda *args: hook if has_hook else None
    )
    operator = RdbmsToStorageOperator(
        task_id="extract",
        source_type="mssql",
        connection="source",
        database="db",
        query="SELECT 0 AS at",
        output_uri=str(tmp_path / "out"),
        column_types={"at": "TIMESTAMP(7)", "id": "BIGINT"},
        type_system="iso",
    )
    assert list(operator.read()["at"]) == [EXACT]
    assert asked == [{"at"}]
