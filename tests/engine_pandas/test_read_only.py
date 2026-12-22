"""The extraction query runs in a read-only session by default, and
``read_only: false`` in the connection turns that off.

SQLite is tested for real. PostgreSQL, MySQL and Ingres have no server in the
tests: fakes check the statement each one sends, not that the server enforces it.
"""

import logging
import sqlite3
from types import SimpleNamespace

import pytest
from sqlalchemy.exc import DatabaseError, ResourceClosedError

from debussy.engine.pandas import rdbms
from debussy.provider.connections import read_only
from debussy.provider.platform.actian import connection as actian


@pytest.fixture
def database(tmp_path):
    path = tmp_path / "source.db"
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE t (id INT)")
        connection.execute("INSERT INTO t VALUES (1), (2)")
    return path


def rows(path) -> int:
    with sqlite3.connect(path) as connection:
        return connection.execute("SELECT count(*) FROM t").fetchone()[0]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, True),
        (True, True),
        ("true", True),
        ("_true", True),
        (False, False),
        ("false", False),
        ("False", False),
        ("0", False),
        ("no", False),
    ],
)
def test_read_only_setting(value, expected):
    settings = {} if value is None else {"read_only": value}
    assert read_only(settings) is expected


def test_select_reads_in_a_read_only_session(database):
    frame = rdbms.read_query(f"sqlite:///{database}", "SELECT * FROM t ORDER BY id")
    assert frame["id"].tolist() == [1, 2]


def test_a_statement_that_writes_fails_and_changes_nothing(database):
    with pytest.raises(DatabaseError, match="readonly database"):
        rdbms.read_query(f"sqlite:///{database}", "DELETE FROM t")
    assert rows(database) == 2


def test_read_only_false_lets_the_query_write_and_warns(database, caplog):
    caplog.set_level(logging.WARNING)
    # The session accepts the DELETE: only reading its (empty) result fails. The
    # DELETE is rolled back, as the pandas read never commits.
    with pytest.raises(ResourceClosedError, match="does not return rows"):
        rdbms.read_query(f"sqlite:///{database}", "DELETE FROM t", read_only=False)
    assert "read_only is off" in caplog.text


def test_read_frame_takes_read_only_from_the_connection(database):
    url = {"url": f"sqlite:///{database}", "read_only": "false"}
    with pytest.raises(ResourceClosedError, match="does not return rows"):
        rdbms.read_frame("sqlite", url, "db", "DELETE FROM t")


class FakeConnection:
    def __init__(self, dialect):
        self.dialect = SimpleNamespace(name=dialect)
        self.statements = []

    def exec_driver_sql(self, statement):
        self.statements.append(statement)


@pytest.mark.parametrize(
    ("dialect", "statement"),
    [
        ("postgresql", "SET TRANSACTION READ ONLY"),
        ("mysql", "SET TRANSACTION READ ONLY"),
        ("mariadb", "SET TRANSACTION READ ONLY"),
        ("sqlite", "PRAGMA query_only = ON"),
    ],
)
def test_each_dialect_sends_its_read_only_statement(dialect, statement):
    connection = FakeConnection(dialect)
    assert rdbms.make_read_only(connection) is True
    assert connection.statements == [statement]


def test_sql_server_has_no_read_only_session_and_says_so(caplog):
    caplog.set_level(logging.WARNING)
    connection = FakeConnection("mssql")
    assert rdbms.make_read_only(connection) is False
    assert connection.statements == []
    assert "Grant the user only SELECT" in caplog.text


class FakeCursor:
    description = [("id",)]

    def __init__(self, executed):
        self.executed = executed

    def execute(self, statement):
        self.executed.append(statement)

    def fetchall(self):
        return [(1,)]

    def close(self):
        pass


class FakeDbapi:
    def __init__(self):
        self.executed = []

    def cursor(self):
        return FakeCursor(self.executed)

    def close(self):
        pass


@pytest.mark.parametrize(
    ("settings", "expected"),
    [
        ({}, ["SET SESSION READ ONLY", "SELECT 1"]),
        ({"read_only": False}, ["SELECT 1"]),
    ],
)
def test_ingres_session(monkeypatch, settings, expected):
    fake = FakeDbapi()
    monkeypatch.setattr(actian, "connect", lambda *_: fake)
    actian.read_query(settings, "db", "SELECT 1")
    assert fake.executed == expected
