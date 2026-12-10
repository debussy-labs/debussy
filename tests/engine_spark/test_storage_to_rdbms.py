"""The Spark load of the reverse ETL: the job
(debussy.engine.spark.storage_to_rdbms), the motif and its configuration."""

import ast
import os
import shutil
import sqlite3
import sys
from pathlib import Path

import inject
import pandas as pd
import pytest

from debussy.core.config.loading import load_yaml_pipeline
from debussy.core.contracts.workflow import build_workflow
from debussy.engine import spark as spark_engine
from debussy.engine.spark import storage_to_rdbms
from debussy.orchestrator.local import LocalWorkflowService, validate_plan

REPO_ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = REPO_ROOT / "examples/reverse_etl/duckdb_to_sqlite_spark/composition.yaml"
ENVIRONMENT = REPO_ROOT / "examples/environment.yaml"
JOB = Path(spark_engine.packaged_file("storage_to_rdbms.py"))
SQLITE_JDBC = "org.xerial:sqlite-jdbc:3.47.1.0"


def test_the_job_imports_only_pyspark_and_the_standard_library():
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
    assert "storage_to_rdbms.py" in spark_engine.ARTIFACTS


def test_a_sqlite_schema_is_a_file_next_to_the_database():
    credentials = {"path": "/data/sakila.db", "database": "retl"}
    assert storage_to_rdbms.sqlite_target(credentials, "retl.stage") == (
        {"path": "/data/retl.db", "database": "retl"},
        "stage",
    )
    assert storage_to_rdbms.sqlite_target(credentials, "stage") == (
        credentials,
        "stage",
    )


def _plan(monkeypatch, **changes):
    from debussy.pipeline.reverse_etl.config import ConfigReverseEtl

    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(REPO_ROOT))
    config, composition_cls = load_yaml_pipeline(EXAMPLE, ENVIRONMENT)
    if changes:
        config = ConfigReverseEtl(
            name=config.name,
            description=config.description,
            dag_parameters=config.dag_parameters,
            extraction_movements=config.movements_parameters,
            environment=config.environment,
            load_engine=changes.get("load_engine", config.load_engine),
            spark_config=changes.get("spark_config", config.spark_config),
        )
    try:
        return build_workflow(config, composition_cls, LocalWorkflowService())
    finally:
        inject.clear()


def _load_tasks(plan):
    return {
        task.id.rpartition(".")[2]: task.spec
        for task in plan.tasks.values()
        if ".storage_to_rdbms." in task.id
    }


def test_the_spark_load_writes_a_staging_table_then_merges_it(monkeypatch):
    plan = _plan(monkeypatch)
    assert validate_plan(plan) == []
    tasks = _load_tasks(plan)
    assert list(tasks) == [
        "begin_films_per_actor",
        "spark_id",
        "stage_credentials",
        "files_to_staging",
        "merge_staging",
        "drop_staging",
        "delete_credentials",
    ]
    submit = tasks["files_to_staging"]
    assert submit.action == "spark.submit"
    assert submit.params["main_file_uri"] == str(JOB)
    driver, url, _, files, table, partitions, batch = submit.params["args"]
    assert (driver, url) == ("org.sqlite.JDBC", "jdbc:sqlite:{path}")
    assert files.endswith("films_per_actor_{{ ds_nodash }}-*.parquet")
    assert table.startswith("reverse_etl.films_per_actor_spark__dby_")
    assert (partitions, batch) == ("", "")
    merge = tasks["merge_staging"]
    assert merge.action == "rdbms.merge"
    assert merge.params["source_table"] == table
    assert merge.params["table_name"] == "reverse_etl.films_per_actor_spark"
    assert tasks["drop_staging"].action == "rdbms.drop_table"
    assert tasks["drop_staging"].params["table_name"] == table
    assert tasks["drop_staging"].always_run
    assert tasks["delete_credentials"].always_run
    assert not merge.always_run


def test_a_runner_with_a_runtime_stops_it_after_the_merge(monkeypatch):
    plan = _plan(
        monkeypatch,
        spark_config={
            "runner": "dataproc",
            "packages": [SQLITE_JDBC],
            "write_partitions": 8,
        },
    )
    tasks = _load_tasks(plan)
    assert list(tasks)[3:8] == [
        "start_spark",
        "files_to_staging",
        "merge_staging",
        "stop_spark",
        "drop_staging",
    ]
    assert tasks["stop_spark"].always_run
    assert tasks["files_to_staging"].params["args"][5] == "8"
    assert (
        tasks["files_to_staging"]
        .params["main_file_uri"]
        .startswith("gs://my-artifacts-bucket/debussy/")
    )


def test_spark_config_alone_means_the_spark_engine():
    from debussy.pipeline.reverse_etl.config import ConfigReverseEtl

    config = ConfigReverseEtl("n", "d", None, [], None, spark_config={})
    assert config.load_engine == "spark"
    assert ConfigReverseEtl("n", "d", None, [], None).load_engine == "pandas"
    with pytest.raises(ValueError, match="Invalid load_engine 'beam'"):
        ConfigReverseEtl("n", "d", None, [], None, load_engine="beam")
    with pytest.raises(ValueError, match="unknown keys partitions"):
        ConfigReverseEtl("n", "d", None, [], None, spark_config={"partitions": 2})


def test_the_spark_load_needs_parquet(monkeypatch, tmp_path):
    text = EXAMPLE.read_text().replace(
        "format: PARQUET", "format: CSV\n      field_delimiter: ','"
    )
    pipeline = tmp_path / "composition.yaml"
    pipeline.write_text(text)
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(REPO_ROOT))
    config, composition_cls = load_yaml_pipeline(pipeline, ENVIRONMENT)
    try:
        with pytest.raises(ValueError, match="load_engine spark loads Parquet files"):
            build_workflow(config, composition_cls, LocalWorkflowService())
    finally:
        inject.clear()


def test_storage_destinations_refuse_a_load_engine(monkeypatch, tmp_path):
    source = REPO_ROOT / "examples/reverse_etl/bigquery_to_storage/composition.yaml"
    pipeline = tmp_path / "composition.yaml"
    pipeline.write_text("load_engine: spark\n" + source.read_text())
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(REPO_ROOT))
    config, composition_cls = load_yaml_pipeline(pipeline, ENVIRONMENT)
    try:
        with pytest.raises(ValueError, match="apply to database destinations"):
            build_workflow(config, composition_cls, LocalWorkflowService())
    finally:
        inject.clear()


def _spark_ready() -> bool:
    try:
        import pyspark  # noqa: F401
    except ModuleNotFoundError:
        return False
    return bool(shutil.which("java") or os.environ.get("JAVA_HOME"))


@pytest.fixture(scope="module")
def spark():
    if not _spark_ready():
        pytest.skip("needs the spark extra and Java")
    import pyspark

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


def test_load_writes_the_files_into_a_staging_table(spark, tmp_path):
    from debussy.engine.pandas.staging import merge_tables, settings_engine

    files = tmp_path / "export"
    files.mkdir()
    for number in range(2):
        pd.DataFrame(
            {
                "id": [number * 2, number * 2 + 1],
                "name": ["a", None],
                "at": pd.to_datetime(
                    ["2022-01-01 10:00:00", "2022-01-02 00:00:00"], utc=True
                ),
            }
        ).to_parquet(files / f"data-{number:012d}.parquet")
    database = tmp_path / "dest.db"
    rows = storage_to_rdbms.load(
        spark,
        driver=storage_to_rdbms.SQLITE_DRIVER,
        jdbc_url=f"jdbc:sqlite:{database}",
        input_uri=str(files / "data-*.parquet"),
        staging_table="stage",
        write_partitions=4,
        batch_size=1,
    )
    assert rows == 4
    with sqlite3.connect(database) as connection:
        loaded = connection.execute("SELECT * FROM stage ORDER BY id").fetchall()
    assert loaded[0] == (0, "a", "2022-01-01 10:00:00.000")
    assert loaded[1][1] is None
    engine = settings_engine(
        {"type": "sqlite", "path": str(database)}, "dest", "sqlite"
    )
    try:
        assert merge_tables(engine, "stage", "dest") == 4
    finally:
        engine.dispose()
