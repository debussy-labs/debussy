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
