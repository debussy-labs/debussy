"""rdbms.merge and rdbms.drop_table locally (debussy.engine.pandas.staging)."""

import json
import sqlite3

import pytest
from sqlalchemy import Column, Integer, MetaData, String, Table
from sqlalchemy.dialects import mysql, postgresql, sqlite

from debussy.engine.pandas import staging
from debussy.engine.pandas.reverse_etl import upsert_statement


@pytest.fixture
def database(tmp_path, monkeypatch):
    path = tmp_path / "dest.db"
    monkeypatch.setenv("DEST_DB", json.dumps({"type": "sqlite", "path": str(path)}))
    with sqlite3.connect(path) as connection:
        connection.executescript(
            "CREATE TABLE stage (id INTEGER, name TEXT);"
            "INSERT INTO stage VALUES (1, 'new'), (2, 'two');"
        )
    return path


def rows(path, table):
    with sqlite3.connect(path) as connection:
        return connection.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()


def test_merge_upserts_by_the_primary_key(database):
    with sqlite3.connect(database) as connection:
        connection.executescript(
            "CREATE TABLE dest (id INTEGER PRIMARY KEY, name TEXT);"
            "INSERT INTO dest VALUES (1, 'old'), (9, 'kept');"
        )
    result = staging.merge_table("stage", "dest", "env:DEST_DB", "sqlite")
    assert result == {"rows": 2, "table": "dest"}
    assert rows(database, "dest") == [(1, "new"), (2, "two"), (9, "kept")]
    staging.merge_table("stage", "dest", "env:DEST_DB", "sqlite")
    assert len(rows(database, "dest")) == 3


def test_a_table_without_a_key_gets_inserts(database):
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE dest (id INTEGER, name TEXT)")
    staging.merge_table("stage", "dest", "env:DEST_DB", "sqlite")
    staging.merge_table("stage", "dest", "env:DEST_DB", "sqlite")
    assert len(rows(database, "dest")) == 4


def test_a_missing_destination_is_created_from_the_staging_table(database):
    staging.merge_table("stage", "dest", "env:DEST_DB", "sqlite")
    assert rows(database, "dest") == [(1, "new"), (2, "two")]


def test_an_empty_staging_table_moves_nothing(database):
    with sqlite3.connect(database) as connection:
        connection.execute("DELETE FROM stage")
    assert staging.merge_table("stage", "dest", "env:DEST_DB", "sqlite")["rows"] == 0


def test_a_missing_staging_table_is_an_error(database):
    with pytest.raises(ValueError, match="Staging table missing does not exist"):
        staging.merge_table("missing", "dest", "env:DEST_DB", "sqlite")


def test_staging_columns_the_destination_lacks_are_an_error(database):
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE dest (id INTEGER PRIMARY KEY)")
    with pytest.raises(ValueError, match=r"Columns \['name'\]"):
        staging.merge_table("stage", "dest", "env:DEST_DB", "sqlite")


def test_sqlite_schemas_are_attached_files(database):
    schema_file = database.with_name("retl.db")
    with sqlite3.connect(schema_file) as connection:
        connection.executescript(
            "CREATE TABLE stage (id INTEGER, name TEXT);"
            "INSERT INTO stage VALUES (5, 'five');"
        )
    staging.merge_table("retl.stage", "retl.dest", "env:DEST_DB", "sqlite")
    assert rows(schema_file, "dest") == [(5, "five")]
    staging.drop_table("retl.stage", "env:DEST_DB", "sqlite")
    with sqlite3.connect(schema_file) as connection:
        names = connection.execute("SELECT name FROM sqlite_master").fetchall()
    assert names == [("dest",)]


def test_drop_ignores_a_missing_table(database):
    assert staging.drop_table("missing", "env:DEST_DB", "sqlite") == "missing"
    staging.drop_table("stage", "env:DEST_DB", "sqlite")
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT name FROM sqlite_master").fetchall() == []


def tables(key=True):
    metadata = MetaData()
    target = Table(
        "dest",
        metadata,
        Column("id", Integer, primary_key=key),
        Column("name", String),
        schema="shop",
    )
    source = Table(
        "stage", metadata, Column("id", Integer), Column("name", String), schema="shop"
    )
    return source, target


@pytest.mark.parametrize(
    ("dialect", "compiler", "expected"),
    [
        ("mysql", mysql.dialect(), "ON DUPLICATE KEY UPDATE name = VALUES(name)"),
        (
            "postgresql",
            postgresql.dialect(),
            "WHERE true ON CONFLICT (id) DO UPDATE SET name = excluded.name",
        ),
        (
            "sqlite",
            sqlite.dialect(),
            "WHERE 1 = 1 ON CONFLICT (id) DO UPDATE SET name = excluded.name",
        ),
    ],
)
def test_merge_statements(dialect, compiler, expected):
    source, target = tables()
    sql = str(
        upsert_statement(dialect, target, ["id", "name"], source).compile(
            dialect=compiler
        )
    )
    assert sql.startswith("INSERT INTO shop.dest (id, name) SELECT")
    assert sql.replace("\n", " ").endswith(expected)


def test_sql_server_merges_the_staging_table():
    source, target = tables()
    sql = str(upsert_statement("mssql", target, ["id", "name"], source))
    assert sql == (
        "MERGE INTO shop.dest WITH (HOLDLOCK) AS target USING shop.stage AS source "
        "ON target.id = source.id WHEN MATCHED THEN UPDATE SET target.name = "
        "source.name WHEN NOT MATCHED THEN INSERT (id, name) VALUES (source.id, "
        "source.name);"
    )


def test_tables_without_a_key_get_insert_select():
    source, target = tables(key=False)
    sql = str(upsert_statement("mssql", target, ["id", "name"], source))
    assert sql.startswith("INSERT INTO shop.dest (id, name) SELECT")


def test_merges_into_other_databases_are_not_supported():
    source, target = tables()
    with pytest.raises(NotImplementedError):
        upsert_statement("nosuchdb", target, ["id", "name"], source)
