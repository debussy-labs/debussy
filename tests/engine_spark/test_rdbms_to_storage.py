"""The Spark job of the RDBMS ingestion (debussy.engine.spark.rdbms_to_storage)."""

import ast
import json
import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest

from debussy.engine import spark as spark_engine
from debussy.engine.pandas.rdbms import with_hash_key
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
            "CREATE TABLE film_actor (actor_id INT, film_id INT, last_update TEXT);"
            "INSERT INTO film_actor VALUES (1, 1, '2006-02-15 05:05:03'),"
            " (2, 3, NULL), (3, 5, '2006-02-15 05:05:03');"
        )
    credentials = tmp_path / "credentials.json"
    credentials.write_text(json.dumps({"path": str(database)}))
    assert rdbms_to_storage.read_credentials(spark, str(credentials)) == {
        "path": str(database)
    }
    output = tmp_path / "out"
    query = "SELECT actor_id, film_id, last_update FROM film_actor"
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
        expected = with_hash_key(pd.read_sql(query, connection))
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
            "actor_id": "INT64",
            "LAST_UPDATE": "TIMESTAMP",
            "_ts_window_start": "TIMESTAMP",
            "geo": "GEOGRAPHY",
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
    assert calls["column_types"] == {} and calls["jdbc_url"] == "jdbc:sqlite:/x.db"
    rdbms_to_storage.main([*args, '{"a": "TIMESTAMP"}'])
    assert calls["column_types"] == {"a": "TIMESTAMP"}
