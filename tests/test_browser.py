"""The tables of a database, and the first rows of a query, for a person to see."""

import datetime as dt
import json
import sqlite3
from contextlib import closing
from types import SimpleNamespace

import pytest

from debussy.application import browser
from debussy.application.browser import Database, TableName, list_tables, read_rows
from debussy.application.errors import ApplicationError
from debussy.connections import variable_name
from debussy.core.config.environment import scaffold
from debussy.core.contracts.rows import Rows
from debussy.engine import source as engine_source
from debussy.engine.source import SourceError
from debussy.provider.cloud import nocloud
from debussy.routing.query import is_select

duckdb = pytest.importorskip("duckdb")


@pytest.fixture
def project(tmp_path, monkeypatch):
    """A project on this machine, with a source and an empty warehouse."""
    answers = scaffold.ask_all(
        lambda question, default: default, {"platform": "none", "name": "dev"}
    )
    text = scaffold.render_environment(scaffold.build_environment(answers))
    (tmp_path / "environment.yaml").write_text(text, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv(nocloud.WAREHOUSE_VARIABLE, str(tmp_path / "dw.duckdb"))
    with closing(sqlite3.connect(tmp_path / "shop.db")) as connection:
        connection.executescript(
            'CREATE TABLE orders (id INTEGER, "the note" TEXT, file BLOB);'
            "INSERT INTO orders VALUES (1, 'a', x'00ff'), (2, NULL, NULL), (3, 'c', '');"
        )
    settings = {"type": "sqlite", "path": str(tmp_path / "shop.db")}
    monkeypatch.setenv(variable_name("shop"), json.dumps(settings))
    return tmp_path


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT * FROM a", True),
        ("-- drop\n(select 'delete; it' FROM a)", True),
        ("WITH x AS (SELECT 1) SELECT * FROM x", True),
        ('SELECT "update" FROM a', True),
        ("SELECT 1; SELECT 2", False),
        ("SELECT * INTO b FROM a", False),
        ("WITH x AS (DELETE FROM a RETURNING *) SELECT * FROM x", False),
        ("DROP TABLE a", False),
        ("", False),
    ],
)
def test_a_query_only_reads(sql, expected):
    assert is_select(sql) is expected


def test_explore_a_source(project):
    shop = Database("shop")
    assert list_tables(shop) == [TableName("orders", "orders")]
    assert list_tables(Database("shop", "main"))[0].sql == "main.orders"
    found = read_rows(shop, "SELECT * FROM orders;\n", limit=2)
    assert found.columns == ["id", "the note", "file"]
    assert found.rows == [["1", "a", "0x00ff"], ["2", None, None]]
    assert found.more
    assert not read_rows(shop, "SELECT 1", limit=1).more
    with pytest.raises(ApplicationError, match="starts with SELECT"):
        read_rows(shop, "DELETE FROM orders")
    with pytest.raises(SourceError, match="The query failed: .*no such column"):
        read_rows(shop, "SELECT nope FROM orders")


def test_a_percent_and_a_colon_are_only_text(project):
    found = read_rows(Database("shop"), "SELECT '100% :x' AS a WHERE 'ab' LIKE 'a%'")
    assert found.rows == [["100% :x"]]


def test_a_connection_without_a_type(project, monkeypatch):
    monkeypatch.setenv(variable_name("other"), "{}")
    with pytest.raises(ApplicationError, match="other does not say its type"):
        list_tables(Database("other"))


def test_explore_the_warehouse(project):
    warehouse = Database()
    assert list_tables(warehouse) == []
    with pytest.raises(ValueError, match="no data yet"):
        read_rows(warehouse, "SELECT 1")
    assert not (project / "dw.duckdb").exists()

    from debussy.provider.cloud.nocloud.duckdb.connection import connect

    with connect() as connection:
        connection.execute("CREATE SCHEMA debussy_raw")
        connection.execute("CREATE SCHEMA debussy_trusted")
        connection.execute("CREATE TABLE debussy_trusted.a (id INTEGER)")
        connection.execute(
            'CREATE TABLE debussy_raw."My orders" AS '
            "SELECT TIMESTAMPTZ '2026-01-01 00:00:00+00' AS at, 1.50 AS total"
        )
        connection.execute("CREATE VIEW debussy_raw.v AS SELECT 1 AS n")
    found = list_tables(warehouse)
    assert found[:2] == [
        TableName('debussy_raw."My orders"', "My orders", "debussy_raw", "Raw"),
        TableName("debussy_raw.v", "v", "debussy_raw", "Raw"),
    ]
    assert found[2].group == "Clean · debussy_trusted"
    found = read_rows(warehouse, 'SELECT * FROM debussy_raw."My orders"')
    assert found.rows == [["2026-01-01 00:00:00+00:00", "1.50"]]
    with pytest.raises(ApplicationError, match="CatalogException"):
        read_rows(warehouse, "SELECT * FROM nope")
    from debussy.provider.cloud.nocloud.duckdb import browse

    with pytest.raises(ValueError, match="Only one SELECT"):
        browse.read("COPY (SELECT 1) TO 'x.csv'", 1)


def test_two_layers_in_one_dataset(project, monkeypatch):
    """Nothing says of which one each table is. Each dataset is asked for once."""
    file = project / "environment.yaml"
    text = file.read_text(encoding="utf-8")
    for name in ("trusted", "refined"):
        text = text.replace(f"debussy_{name}", "dw")
    file.write_text(text, encoding="utf-8")
    asked = []

    def tables(catalog, schemas, connection_id=None):
        asked.extend(schemas)
        return ["`p.DW.a`", "`p.other.b`", "`p.debussy_raw.c`"]

    monkeypatch.setattr(
        browser.warehouses,
        "implementation",
        lambda name: SimpleNamespace(tables=tables),
    )
    groups = [table.group for table in list_tables(Database())]
    assert groups == ["Raw · debussy_raw", "Clean and Enhanced · DW", "other"]
    assert asked == ["debussy_raw", "dw", "debussy_reverse_etl", "debussy_temp"]


@pytest.mark.parametrize(
    ("name", "place"),
    [
        ("`my-project.raw.orders`", ("raw", "orders")),
        ('"ana"."My.orders"', ("ana", "My.orders")),
        ("cat.raw.orders", ("raw", "orders")),
        ('"orders"', ("", "orders")),
    ],
)
def test_where_a_table_is(name, place):
    assert browser.place_of(name) == place


def test_a_warehouse_that_cannot_be_explored(project, monkeypatch):
    monkeypatch.setattr(
        browser.warehouses, "implementation", lambda name: SimpleNamespace()
    )
    with pytest.raises(ApplicationError, match="duckdb cannot be explored yet"):
        list_tables(Database())


def test_a_long_value_is_cut():
    assert browser._text("x" * 3000) == "x" * 2000 + "..."
    assert browser._text(dt.date(2026, 1, 1)) == "2026-01-01"


class Cursor:
    description = (("id",),)

    def __init__(self, ran):
        self.ran = ran

    def execute(self, sql):
        self.ran.append(sql)

    def fetchmany(self, count):
        return [[n] for n in range(5)][:count]

    def close(self):
        self.ran.append("closed")


def test_a_source_with_a_connection_of_its_own():
    ran = []
    connection = SimpleNamespace(cursor=lambda: Cursor(ran))
    source = engine_source.Source(SimpleNamespace(), connection, str)
    assert source.read("SELECT 1", 2) == Rows(["id"], [(0,), (1,)], True)
    assert ran == ["SELECT 1", "closed"]


def test_a_driver_that_reads_every_row_gets_a_limit():
    ran = []
    result = SimpleNamespace(
        keys=lambda: ["id"], fetchmany=lambda count: [(1,)], close=lambda: None
    )
    connection = SimpleNamespace(
        exec_driver_sql=lambda sql, **_: ran.append(sql) or result
    )
    entry = SimpleNamespace(LIMIT_ROWS="SET ROWCOUNT {limit}")
    source = engine_source.Source(entry, connection, str)
    assert source.read("SELECT 1", 500) == Rows(["id"], [(1,)], False)
    assert ran == ["SET ROWCOUNT 501", "SELECT 1"]
