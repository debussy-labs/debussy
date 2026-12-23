"""Ingres sources (``source.type: ingres``): the Actian connection, read over
a DB-API connection by the pandas engine, and the Spark engine's JDBC URL.

No Ingres server runs in the tests: a SQLite connection stands in for the
DB-API connection, so the pandas engine's output can be compared with the one
of a SQLite source."""

import json
import sqlite3

import pyarrow.parquet as pq
import pytest

from debussy.engine.pandas import rdbms
from debussy.engine.spark import rdbms_to_storage as spark_job
from debussy.engine.spark import storage_to_rdbms as load_job
from debussy.engine.spark.jdbc import driver_artifacts, jdbc
from debussy.provider.platform.actian import connection as actian
from debussy.registry.providers import missing_extra

QUERY = "SELECT * FROM film_actor ORDER BY actor_id"
TYPES = {"last_update": "TIMESTAMP", "actor_id": "INT64"}
SETTINGS = {"host": "db.example.com", "user": "u", "password": "p"}


@pytest.fixture
def sakila(tmp_path):
    path = tmp_path / "sakila.db"
    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE TABLE film_actor (actor_id INT, film_id INT, last_update TEXT)"
        )
        connection.executemany(
            "INSERT INTO film_actor VALUES (?, ?, ?)",
            [(1, 10, "2006-02-15 04:05:03"), (2, None, "2006-02-15 10:00:00")],
        )
    return path


def test_odbc_string():
    assert actian.odbc_string(SETTINGS, "sakila") == (
        "DRIVER={Ingres};SERVERTYPE=INGRES;SERVER=@db.example.com,tcp_ip,27832;"
        "DATABASE=sakila;UID=u;PWD=p"
    )
    own = actian.odbc_string(
        {
            **SETTINGS,
            "port": "VW",
            "database": "db",
            "odbc_driver": "Actian AC",
            "odbc_options": {"encrypt": "on"},
        },
        "sakila",
    )
    assert own.startswith(
        "DRIVER={Actian AC};SERVERTYPE=INGRES;SERVER=@db.example.com,tcp_ip,VW;"
    )
    assert "DATABASE=db;" in own
    assert own.endswith(";encrypt=on")


def test_odbc_driver_name_from_the_environment(monkeypatch):
    monkeypatch.setenv("DEBUSSY__ACTIAN__ODBC_DRIVER", "Actian XX")
    assert actian.odbc_string(SETTINGS, "d").startswith("DRIVER={Actian XX};")


def test_jdbc_url():
    assert actian.jdbc_url(SETTINGS, "sakila") == (
        "jdbc:ingres://db.example.com:27839/sakila"
    )
    assert (
        actian.jdbc_url(
            {**SETTINGS, "jdbc_port": 1234, "jdbc_options": ";encryption=on"}, "d"
        )
        == "jdbc:ingres://db.example.com:1234/d;encryption=on"
    )


def test_connection_errors():
    with pytest.raises(ValueError, match="unknown driver 'native'"):
        actian.driver_of({"driver": "native"})
    with pytest.raises(ValueError, match="host is required"):
        actian.jdbc_url({}, "d")
    with pytest.raises(ValueError, match="no database"):
        actian.jdbc_url(SETTINGS, None)


def test_the_jar_named_by_the_connection_or_the_environment(monkeypatch):
    assert actian.jdbc_jar({"jar": "~/iijdbc.jar"}).endswith("/iijdbc.jar")
    monkeypatch.setenv("DEBUSSY__ACTIAN__JDBC_JAR", "/opt/iijdbc.jar")
    assert actian.jdbc_jar({}) == "/opt/iijdbc.jar"


def test_missing_drivers_name_their_extras():
    assert "debussy[actian]" in missing_extra(ModuleNotFoundError(name="pyodbc"))
    assert "debussy[actian-jdbc]" in missing_extra(ModuleNotFoundError(name="jpype"))


def test_the_pandas_engine_reads_ingres_like_any_source(sakila, tmp_path, monkeypatch):
    """The same file as a SQLite source: hash key, casts, Parquet."""
    opened = []

    def connect(settings, database):
        opened.append((settings["driver"], database))
        return sqlite3.connect(sakila)

    monkeypatch.setattr(actian, "connect", connect)
    # SQLite has no SET SESSION: the read-only session is tested in
    # test_read_only.py.
    monkeypatch.setenv(
        "INGRES", json.dumps({**SETTINGS, "driver": "jdbc", "read_only": False})
    )
    monkeypatch.setenv("SQLITE", json.dumps({"path": str(sakila)}))
    common = {"database": "sakila", "query": QUERY, "column_types": TYPES}
    ingres = rdbms.rdbms_to_storage(
        source_type="ingres",
        connection="env:INGRES",
        output_uri=str(tmp_path / "ingres"),
        **common,
    )
    sqlite = rdbms.rdbms_to_storage(
        source_type="sqlite",
        connection="env:SQLITE",
        output_uri=str(tmp_path / "sqlite"),
        **common,
    )
    assert opened == [("jdbc", "sakila")]
    assert ingres["rows"] == 2
    assert pq.read_table(ingres["path"]).equals(pq.read_table(sqlite["path"]))


def test_spark_urls_take_the_jdbc_port_else_the_port():
    _, url = jdbc("mysql")
    fill = spark_job._Missing
    assert url.format_map(fill({"host": "h", "port": 3306, "database": "d"})) == (
        "jdbc:mysql://h:3306/d"
    )
    own = fill({"host": "h", "port": 1, "jdbc_port": 2, "database": "d"})
    own["jdbc_options"] = "?useSSL=true"
    assert url.format_map(own) == "jdbc:mysql://h:2/d?useSSL=true"
    assert url.format_map(fill({"host": "h", "database": "d"})) == (
        "jdbc:mysql://h:{jdbc_port|port}/d"
    )
    assert load_job._Missing({"port": 5}).__missing__("jdbc_port|port") == 5


def test_the_spark_engine_url():
    driver, url = jdbc("ingres")
    assert driver == "com.ingres.jdbc.IngresDriver"
    filled = url.format_map(spark_job._Missing({"host": "h", "database": "d"}))
    assert filled == "jdbc:ingres://h:27839/d"
    own = url.format_map(
        spark_job._Missing(
            {"host": "h", "database": "d", "jdbc_port": 1, "jdbc_options": ";a=b"}
        )
    )
    assert own == "jdbc:ingres://h:1/d;a=b"
    assert driver_artifacts()["ingres"] == "com.ingres.jdbc:iijdbc"


def test_a_missing_spark_driver_says_how_to_add_it():
    error = spark_job.missing_driver(
        Exception("java.lang.ClassNotFoundException: com.ingres.jdbc.IngresDriver"),
        "com.ingres.jdbc.IngresDriver",
    )
    assert "engine.packages" in str(error)
    assert "com.ingres.jdbc:iijdbc" in str(error)
    assert spark_job.missing_driver(Exception("timeout"), "x") is None
