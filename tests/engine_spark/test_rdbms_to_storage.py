"""The Spark job of the RDBMS ingestion (debussy.engine.spark.rdbms_to_storage)."""

import ast
import json
import logging
import sqlite3
import sys
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest

from debussy.engine import spark as spark_engine
from debussy.engine.pandas.rdbms import read_connection, with_hash_key
from debussy.engine.spark import rdbms_to_storage

JOB = Path(spark_engine.packaged_file("rdbms_to_storage.py"))
SQLITE_JDBC = "org.xerial:sqlite-jdbc:3.47.1.0"


def test_the_job_imports_only_pyspark_and_the_standard_library():
    """It runs where Debussy is not installed."""
    tree = ast.parse(JOB.read_text())
    modules = {
        alias.name.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    } | {
        node.module.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module
    }
    assert modules - {"pyspark"} <= set(sys.stdlib_module_names)


def test_the_artifacts_are_files_of_the_package():
    for name in spark_engine.ARTIFACTS:
        assert Path(spark_engine.packaged_file(name)).is_file()
    assert spark_engine.artifact_uri("gs://b/artifacts/", "x.py").startswith(
        "gs://b/artifacts/debussy/"
    )


def test_missing_placeholders_stay():
    url = "jdbc:sqlite:{path}"
    assert url.format_map(rdbms_to_storage._Missing({"path": "/x.db"})) == (
        "jdbc:sqlite:/x.db"
    )
    assert "{host}".format_map(rdbms_to_storage._Missing({})) == "{host}"


@pytest.fixture(scope="module")
def spark():
    pyspark = pytest.importorskip("pyspark")
    session = (
        pyspark.sql.SparkSession.builder.master("local[1]")
        .appName("debussy-tests")
        .config("spark.jars.packages", SQLITE_JDBC)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_extract_matches_the_pandas_engine(spark, tmp_path):
    database = tmp_path / "sakila.db"
    with sqlite3.connect(database) as connection:
        connection.executescript(
            "CREATE TABLE film_actor"
            " (actor_id INT, film_id INT, last_update TEXT, photo BLOB);"
            "INSERT INTO film_actor VALUES (1, 1, '2006-02-15 05:05:03', x'0001FEFF'),"
            " (2, 3, NULL, NULL), (3, 5, '2006-02-15 05:05:03', x'616263');"
        )
    credentials = tmp_path / "credentials.json"
    credentials.write_text(json.dumps({"path": str(database)}))
    assert rdbms_to_storage.read_credentials(spark, str(credentials)) == {
        "path": str(database)
    }
    output = tmp_path / "out"
    query = "SELECT actor_id, film_id, last_update, photo FROM film_actor"
    rdbms_to_storage.extract(
        spark,
        driver="org.sqlite.JDBC",
        jdbc_url=f"jdbc:sqlite:{database}",
        query=query,
        output_uri=str(output),
    )
    assert not (output / "_SUCCESS").exists()
    written = pd.read_parquet(output).sort_values("actor_id").reset_index(drop=True)
    with sqlite3.connect(database) as connection:
        expected = with_hash_key(read_connection(connection, query))
    assert list(written["_hash_key"]) == list(expected["_hash_key"])


def test_extract_casts_to_the_raw_table_types(spark, tmp_path):
    """SQLite returns timestamps as text; BigQuery refuses to load text into a
    TIMESTAMP column, so the job casts to the raw table's types."""
    database = tmp_path / "sakila.db"
    with sqlite3.connect(database) as connection:
        connection.executescript(
            "CREATE TABLE film_actor (actor_id INT, film_id INT, last_update TEXT);"
            "INSERT INTO film_actor VALUES (1, 1, '2006-02-15 05:05:03'), (2, 3, NULL);"
        )
    output = tmp_path / "out"
    query = "SELECT actor_id, film_id, last_update FROM film_actor"
    rdbms_to_storage.extract(
        spark,
        driver="org.sqlite.JDBC",
        jdbc_url=f"jdbc:sqlite:{database}",
        query=query,
        output_uri=str(output),
        column_types={
            "actor_id": "bigint",
            "LAST_UPDATE": "timestamp",
            "_ts_window_start": "timestamp",
        },
    )
    import pyarrow.parquet as pq

    schema = pq.read_schema(next(output.glob("*.parquet")))
    assert str(schema.field("actor_id").type) == "int64"
    assert str(schema.field("last_update").type) == "timestamp[us, tz=UTC]"
    assert "_ts_window_start" not in schema.names
    written = pd.read_parquet(output).sort_values("actor_id").reset_index(drop=True)
    assert written["last_update"][0] == pd.Timestamp("2006-02-15 05:05:03", tz="UTC")
    assert pd.isna(written["last_update"][1])
    with sqlite3.connect(database) as connection:
        expected = with_hash_key(pd.read_sql(query, connection))
    assert list(written["_hash_key"]) == list(expected["_hash_key"])


@contextmanager
def query_errors():
    """PySpark logs a query error with loggers that do not propagate. pytest then adds
    its own handler to them, and they give it a JSON formatter, which every later test
    of the same process would see."""
    try:
        yield
    finally:
        for name, logger in logging.getLogger().manager.loggerDict.items():
            if name in ("DataFrameQueryContextLogger", "SQLQueryContextLogger"):
                logger.propagate = True


@pytest.mark.parametrize(
    ("source", "value", "spark_type", "expected"),
    [
        ("string", "4.990", "decimal(10,2)", "4.99"),
        ("string", "4.999", "decimal(10,2)", None),
        ("string", "words", "decimal(10,2)", None),
        ("decimal(10,3)", "4.990", "decimal(10,2)", "4.99"),
        ("decimal(10,3)", "4.999", "decimal(10,2)", None),
        ("decimal(10,0)", "12345", "decimal(4,0)", None),
        ("double", "0.30000000000000004", "decimal(10,2)", "0.30"),
        ("bigint", "70000", "smallint", None),
        ("bigint", "7", "smallint", "7"),
        ("double", "1.5", "int", None),
        ("string", "12", "bigint", "12"),
        ("boolean", "true", "int", "1"),
    ],
)
@pytest.mark.parametrize("ansi", ["true", "false"])
def test_a_number_that_does_not_fit_fails(
    spark, source, value, spark_type, expected, ansi
):
    """Spark alone rounds it, or turns it into NULL or another number."""
    spark.conf.set("spark.sql.ansi.enabled", ansi)
    frame = spark.sql(f"SELECT CAST('{value}' AS {source}) AS a UNION ALL SELECT NULL")
    cast = rdbms_to_storage.cast_columns(frame, {"a": spark_type})
    # Spark 4 refuses some of these itself.
    errors = "Column a: a value does not fit|CAST_INVALID_INPUT|OUT_OF_RANGE|OVERFLOW"
    if expected is None:
        with query_errors(), pytest.raises(Exception, match=errors):
            cast.collect()
    else:
        assert {row.a for row in cast.collect()} == {Decimal(expected), None}


def test_main_reads_the_optional_column_types(monkeypatch):
    calls = {}

    class Session:
        builder = None

    monkeypatch.setattr(
        rdbms_to_storage, "read_credentials", lambda spark, uri: {"path": "/x.db"}
    )
    monkeypatch.setattr(
        rdbms_to_storage, "extract", lambda spark, **kwargs: calls.update(kwargs)
    )
    pyspark = pytest.importorskip("pyspark")
    builder = pyspark.sql.SparkSession.builder
    fake = type(
        "Fake",
        (),
        {
            "sparkContext": type("C", (), {"setLogLevel": lambda self, level: None})(),
            "stop": lambda self: None,
        },
    )()
    monkeypatch.setattr(type(builder), "getOrCreate", lambda self: fake)
    args = ["d", "jdbc:sqlite:{path}", "c.json", "SELECT 1", "ts", "/out"]
    rdbms_to_storage.main(args)
    assert calls["column_types"] == {}
    assert calls["jdbc_url"] == "jdbc:sqlite:/x.db"
    rdbms_to_storage.main([*args, '{"a": "timestamp"}'])
    assert calls["column_types"] == {"a": "timestamp"}
