"""The Spark job of the RDBMS ingestion (debussy.engine.spark.rdbms_to_storage)."""

import ast
import json
import logging
import sqlite3
import sys
from contextlib import contextmanager
from datetime import datetime, time
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest

from debussy.engine import spark as spark_engine
from debussy.engine.casts import spark_types
from debussy.engine.pandas import rdbms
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


DERBY = "org.apache.derby.iapi.jdbc.AutoloadedDriver"


@pytest.fixture(scope="module")
def derby(spark):
    """A database of the Derby in Spark, whose timestamps have nine digits."""
    url = "jdbc:derby:memory:debussy;create=true"
    connection = spark._jvm.java.sql.DriverManager.getConnection(url)
    statement = connection.createStatement()
    statement.execute("CREATE TABLE t (id INT, seen TIMESTAMP)")
    statement.execute(
        "INSERT INTO t VALUES (1, '2024-01-31 12:00:00.1234567'),"
        " (2, '9999-12-31 00:00:00'), (3, NULL)"
    )
    connection.close()
    return url


@pytest.mark.parametrize(
    ("spark_type", "expected", "warns"),
    [
        (
            "TIMESTAMP(7)",
            ["2024-01-31 12:00:00.1234567", "9999-12-31 00:00:00.0", None],
            False,
        ),
        (
            "TIMESTAMP(7) WITH TIME ZONE",
            ["2024-01-31 12:00:00.1234567+00:00", "9999-12-31 00:00:00.0+00:00", None],
            False,
        ),
        (
            "timestamp_ntz",
            [datetime(2024, 1, 31, 12, 0, 0, 123456), datetime(9999, 12, 31), None],
            True,
        ),
    ],
)
def test_the_digits_finer_than_microseconds(
    spark, derby, tmp_path, caplog, spark_type, expected, warns
):
    import pyarrow.parquet as pq

    output = tmp_path / "out"
    rdbms_to_storage.extract(
        spark,
        driver=DERBY,
        jdbc_url=derby,
        query="SELECT id, seen FROM t",
        output_uri=str(output),
        column_types={"seen": spark_type, "_ts_window_start": "TIMESTAMP(7)"},
    )
    rows = pq.read_table(output).sort_by("ID").to_pydict()
    assert rows["SEEN"] == expected
    assert ("more than 6 digits of fractional seconds in SEEN" in caplog.text) == warns


@pytest.mark.parametrize("folder", ["out", "_ts_window_start=2006-02-15 00:00:00"])
def test_a_second_extraction_replaces_the_files(spark, derby, tmp_path, folder):
    """Spark alone cannot replace a folder with a ``:`` in its name."""
    output = tmp_path / folder

    def extract(where):
        rdbms_to_storage.extract(
            spark,
            driver=DERBY,
            jdbc_url=derby,
            query=f"SELECT id FROM t WHERE {where}",
            output_uri=str(output),
        )
        return ids()

    def ids():
        files = [pd.read_parquet(file) for file in output.glob("*.parquet")]
        return sorted(pd.concat(files)["ID"])

    assert extract("id < 3") == [1, 2]
    assert extract("id = 3") == [3]
    with pytest.raises(Exception, match="MISSING"):
        extract("missing = 1")
    assert ids() == [3]


def test_a_time_of_day_loads_into_duckdb(spark, tmp_path):
    """Spark reads one over JDBC as a timestamp with a time zone, which DuckDB does not
    turn into a time, so the job reads it as text."""
    duckdb = pytest.importorskip("duckdb")
    url = "jdbc:derby:memory:debussy_times;create=true"
    connection = spark._jvm.java.sql.DriverManager.getConnection(url)
    statement = connection.createStatement()
    statement.execute("CREATE TABLE t (opens TIME, label VARCHAR(16))")
    statement.execute("INSERT INTO t VALUES ('09:30:15', '23:59:59.9999999')")
    connection.close()
    output = tmp_path / "out"
    rdbms_to_storage.extract(
        spark,
        driver=DERBY,
        jdbc_url=url,
        query="SELECT opens, label FROM t",
        output_uri=str(output),
        column_types=spark_types({"opens": "TIME", "label": "TIME(3)"}),
    )
    with duckdb.connect() as warehouse:
        warehouse.execute("CREATE TABLE t (opens TIME, label TIME)")
        warehouse.execute(
            f"INSERT INTO t SELECT opens, label FROM read_parquet('{output}/*.parquet')"
        )
        assert warehouse.execute("FROM t").fetchall() == [
            (time(9, 30, 15), time(23, 59, 59, 999999))
        ]


def test_a_time_as_a_timestamp_keeps_its_microseconds(spark):
    """Actian reads a TIME of a file as a timestamp."""
    frame = spark.createDataFrame([("23:59:59.9999999",), (None,)], "opens string")
    cast = rdbms_to_storage.cast_columns(frame, {"opens": "TIME AS TIMESTAMP"})
    assert cast.schema["opens"].dataType.typeName() == "timestamp_ntz"
    assert [row.opens for row in cast.collect()] == [
        datetime(1970, 1, 1, 23, 59, 59, 999999),
        None,
    ]


def test_the_engines_write_the_same_text_for_an_exact_time():
    """The job cannot import Debussy, so each has its own rules."""
    theirs = [
        (pattern, replacement.replace("$", "\\"))
        for pattern, replacement in (
            *rdbms_to_storage._EXACT_TEXT,
            rdbms_to_storage._EXACT_UTC,
        )
    ]
    assert theirs == [*rdbms._EXACT_TEXT, rdbms._EXACT_UTC]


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
