"""Reverse ETL into a database with pandas (debussy.engine.pandas.reverse_etl)."""

import json
import sqlite3
from pathlib import Path

import pytest

from debussy.core.contracts.tasks import Capability
from debussy.engine.pandas import reverse_etl
from debussy.engine.pandas.reverse_etl import storage_to_rdbms
from debussy.orchestrator.local import validate_plan
from debussy.pipeline.reverse_etl.motif.storage_to_rdbms import (
    StorageToRdbmsQueryMotif,
)
from debussy.provider.database.mssql.dialect import upsert_parameters
from debussy.provider.database.sqlite.dialect import attach_schema

REPO_ROOT = Path(__file__).resolve().parents[2]

CSV = (
    "id,name,score\n"
    '1,"O\'Brien, Pat",10\n'  # a quote and the delimiter in the data
    "2,,\n"  # empty fields are NULL
    "3,NULL,30\n"  # the text NULL is text
)


@pytest.fixture
def destination(tmp_path, monkeypatch):
    """A SQLite database, named by a secret, and the CSV file to load."""
    path = tmp_path / "dest.db"
    monkeypatch.setenv("DEST_DB", json.dumps({"url": f"sqlite:///{path}"}))
    csv = tmp_path / "export" / "data.csv"
    csv.parent.mkdir()
    csv.write_text(CSV)
    return path, csv


def rows(path, table="scores"):
    with sqlite3.connect(path) as connection:
        return connection.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()


def test_upsert_by_primary_key(destination):
    path, csv = destination
    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE TABLE scores (id INTEGER PRIMARY KEY, name TEXT, score INT)"
        )
        connection.execute("INSERT INTO scores VALUES (1, 'old', 1), (9, 'kept', 9)")

    result = storage_to_rdbms(str(csv), "scores", "env:DEST_DB")

    assert result == {"rows": 3, "files": 1, "table": "scores"}
    assert rows(path) == [
        (1, "O'Brien, Pat", 10),
        (2, None, None),
        (3, "NULL", 30),
        (9, "kept", 9),
    ]
    # Loading the same file again changes nothing.
    storage_to_rdbms(str(csv), "scores", "env:DEST_DB")
    assert len(rows(path)) == 4


def test_a_sqlite_schema_is_an_attached_file_next_to_the_database(destination):
    path, csv = destination
    result = storage_to_rdbms(str(csv), "reverse_etl.scores", "env:DEST_DB")
    assert result["rows"] == 3
    attached = path.parent / "reverse_etl.db"
    assert rows(attached)[0] == (1, "O'Brien, Pat", 10)
    with sqlite3.connect(path) as connection:  # the main file is untouched
        assert connection.execute("SELECT name FROM sqlite_master").fetchall() == []
    # With a primary key, loading again updates by key.
    with sqlite3.connect(attached) as connection:
        connection.execute("DROP TABLE scores")
        connection.execute(
            "CREATE TABLE scores (id INTEGER PRIMARY KEY, name TEXT, score INT)"
        )
    storage_to_rdbms(str(csv), "reverse_etl.scores", "env:DEST_DB")
    storage_to_rdbms(str(csv), "reverse_etl.scores", "env:DEST_DB")
    assert len(rows(attached)) == 3


def test_a_null_in_a_json_column_is_a_null(destination):
    """And not the JSON value ``null``, which is a text in SQLite."""
    path, csv = destination
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE scores (id INT PRIMARY KEY, name JSON)")
    csv.write_text("id,name\n1,\n")
    storage_to_rdbms(str(csv), "scores", "env:DEST_DB")
    assert rows(path) == [(1, None)]


def test_a_sqlite_schema_needs_a_file_and_a_plain_name(monkeypatch, tmp_path):
    from sqlalchemy import create_engine

    with pytest.raises(ValueError, match="needs a database file"):
        attach_schema(create_engine("sqlite://"), "reverse_etl")
    engine = create_engine(f"sqlite:///{tmp_path / 'd.db'}")
    with pytest.raises(ValueError, match="letters, digits and _"):
        attach_schema(engine, 'x"; DROP')


def test_a_table_with_only_key_columns_keeps_existing_rows(destination):
    path, csv = destination
    csv.write_text("id\n1\n2\n")
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE scores (id INTEGER PRIMARY KEY)")
        connection.execute("INSERT INTO scores VALUES (1)")
    storage_to_rdbms(str(csv), "scores", "env:DEST_DB")
    assert rows(path) == [(1,), (2,)]


def test_a_table_without_a_key_gets_inserts(destination):
    path, csv = destination
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE scores (id INT, name TEXT, score INT)")
    storage_to_rdbms(str(csv), "scores", "env:DEST_DB")
    storage_to_rdbms(str(csv), "scores", "env:DEST_DB")
    assert len(rows(path)) == 6


def test_a_missing_table_is_created(destination):
    path, csv = destination
    storage_to_rdbms(str(csv), "scores", "env:DEST_DB")
    assert rows(path)[0] == (1, "O'Brien, Pat", 10.0)
    assert len(rows(path)) == 3


def test_columns_the_table_lacks_are_an_error(destination):
    path, csv = destination
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE scores (id INTEGER PRIMARY KEY)")
    with pytest.raises(ValueError, match=r"\['name', 'score'\] are not in table"):
        storage_to_rdbms(str(csv), "scores", "env:DEST_DB")


def test_an_empty_file_loads_nothing(destination):
    path, csv = destination
    csv.write_text("id,name,score\n")
    assert storage_to_rdbms(str(csv), "scores", "env:DEST_DB")["rows"] == 0
    assert not path.exists() or rows_or_none(path) is None


def rows_or_none(path):
    with sqlite3.connect(path) as connection:
        return connection.execute(
            "SELECT name FROM sqlite_master WHERE name = 'scores'"
        ).fetchone()


def test_cloud_storage_files_are_read_from_the_storage_root(
    destination, tmp_path, monkeypatch
):
    path, csv = destination
    root = tmp_path / "root"
    (root / "bucket" / "retl").mkdir(parents=True)
    (root / "bucket" / "retl" / "data.csv").write_text("id;name\n1;a\n")
    monkeypatch.setenv("DEBUSSY__NOCLOUD__STORAGE_ROOT", str(root))
    storage_to_rdbms(
        "gs://bucket/retl/data.csv", "scores", "env:DEST_DB", field_delimiter=";"
    )
    assert rows(path) == [(1, "a")]


def test_a_connection_id_reads_its_variable(destination, monkeypatch):
    path, csv = destination
    monkeypatch.setenv(
        "DEBUSSY__CONNECTION__LOCAL_DB",
        json.dumps({"type": "sqlite", "path": str(path)}),
    )
    storage_to_rdbms(str(csv), "scores", "local_db")
    assert len(rows(path)) == 3


@pytest.mark.parametrize(
    ("settings", "expected"),
    [
        ({"url": "mysql+pymysql://u@h/db"}, "mysql"),
        ({"url": "postgresql+psycopg://u@h/db"}, "postgresql"),
        ({"type": "postgres"}, "postgresql"),
        ({"type": "mariadb"}, "mysql"),
        ({"type": "sqlserver"}, "mssql"),
        ({"url": "mssql+pymssql://u@h/db"}, "mssql"),
        ({}, "mysql"),
    ],
)
def test_database_type(settings, expected):
    assert reverse_etl.database_type(settings, "mysql") == expected


def test_unknown_database_types_are_an_error():
    with pytest.raises(ValueError, match="Unsupported database type 'nosuchdb'"):
        reverse_etl.database_type({"type": "nosuchdb"}, "mysql")


def _table(primary_key=True):
    from sqlalchemy import Column, Integer, MetaData, String, Table

    return Table(
        "scores",
        MetaData(),
        Column("id", Integer, primary_key=primary_key),
        Column("name", String(10)),
        schema="shop",
    )


@pytest.mark.parametrize(
    ("dialect", "expected"),
    [
        ("mysql", "ON DUPLICATE KEY UPDATE name = VALUES(name)"),
        ("postgresql", "ON CONFLICT (id) DO UPDATE SET name = excluded.name"),
        ("sqlite", "ON CONFLICT (id) DO UPDATE SET name = excluded.name"),
    ],
)
def test_upsert_statements(dialect, expected):
    from importlib import import_module

    statement = reverse_etl.upsert_statement(dialect, _table(), ["id", "name"])
    sql_dialect = import_module(f"sqlalchemy.dialects.{dialect}").dialect()
    assert expected in str(statement.compile(dialect=sql_dialect))


def test_sql_server_upserts_with_a_merge_by_primary_key():
    """With parameters of its own, for SQL Server to compile it once and not per row."""
    statement = reverse_etl.upsert_statement("mssql", _table(), ["id", "name"])
    assert str(statement) == (
        "EXEC sp_executesql N'MERGE INTO shop.scores WITH (HOLDLOCK) AS target "
        "USING (VALUES (@p0, @p1)) AS source (id, name) "
        "ON target.id = source.id "
        "WHEN MATCHED THEN UPDATE SET target.name = source.name "
        "WHEN NOT MATCHED THEN INSERT (id, name) VALUES (source.id, source.name);', "
        "N'@p0 INTEGER, @p1 VARCHAR(MAX)', @p0 = :p0, @p1 = :p1"
    )
    rows = [{"id": 1, "name": "a"}]
    assert upsert_parameters(["id", "name"], rows) == [{"p0": 1, "p1": "a"}]


def test_sql_server_takes_bytes_as_a_binary_literal():
    """pymssql writes ``bytes`` as a text, which a binary column refuses."""
    (row,) = upsert_parameters(["id", "photo"], [{"id": 1, "photo": b"\x00\xff"}])
    assert row == {"p0": 1, "p1": bytearray(b"\x00\xff")}
    assert isinstance(row["p1"], bytearray)


def test_the_parameters_of_sql_server_cut_no_value():
    """One with the length of its column would cut a longer value with no error."""
    from sqlalchemy import Column, MetaData, Numeric, Table
    from sqlalchemy.dialects import mssql
    from sqlalchemy.types import NullType

    columns = {
        "code": mssql.VARCHAR(20, collation="Latin1_General_BIN2"),
        "name": mssql.NVARCHAR(20),
        "photo": mssql.VARBINARY(8),
        "scan": mssql.IMAGE(),
        "price": Numeric(10, 2),
        "at": mssql.DATETIME2(6),
        "place": NullType(),
    }
    table = Table(
        "t",
        MetaData(),
        *(Column(n, kind, primary_key=n == "code") for n, kind in columns.items()),
    )
    statement = str(reverse_etl.upsert_statement("mssql", table, list(columns)))
    assert (
        "N'@p0 VARCHAR(MAX), @p1 NVARCHAR(MAX), @p2 VARBINARY(MAX), "
        "@p3 VARBINARY(MAX), @p4 NUMERIC(10, 2), @p5 DATETIME2(6), @p6 NVARCHAR(MAX)'"
    ) in statement


def test_sql_server_merges_quote_names_and_keep_key_only_rows():
    from sqlalchemy import Column, Integer, MetaData, Table

    table = Table("order", MetaData(), Column("it's id", Integer, primary_key=True))
    statement = str(reverse_etl.upsert_statement("mssql", table, ["it's id"]))
    assert "N'MERGE INTO [order] WITH (HOLDLOCK)" in statement
    assert "ON target.[it''s id] = source.[it''s id]" in statement
    assert "WHEN MATCHED" not in statement


def test_sql_server_tables_without_a_key_get_inserts():
    statement = reverse_etl.upsert_statement("mssql", _table(False), ["id", "name"])
    assert statement.is_insert


def test_upserts_into_other_databases_are_not_supported():
    with pytest.raises(NotImplementedError, match="nosuchdb"):
        reverse_etl.upsert_statement("nosuchdb", _table(), ["id", "name"])


def test_the_motif_is_a_named_action_with_plain_params():
    from tests.resource.workflow_for_testing import WorkflowServiceForTesting

    motif = StorageToRdbmsQueryMotif(
        name="to_db",
        connection="mysql_dev",
        destination_table="shop.scores",
        workflow_service=WorkflowServiceForTesting(),
        config=None,
    )
    motif.setup(storage_uri_prefix="gs://bucket/{{ ds }}/data.csv")
    (spec,) = motif.tasks()
    assert spec.action == "storage.to_rdbms"
    assert spec.params["connection"] == "mysql_dev"
    assert spec.templated == {"storage_file_uri", "table_name"}
    assert Capability.NATIVE_OPERATOR not in spec.required_capabilities
    assert all(isinstance(value, str | None) for value in spec.params.values())


def test_the_local_orchestrator_runs_storage_to_rdbms():
    from debussy.orchestrator.local.actions import actions

    assert actions.resolve("storage.to_rdbms") is storage_to_rdbms


def test_the_mysql_example_is_valid_locally():
    import inject

    from debussy.core.config.loading import load_yaml_pipeline
    from debussy.core.contracts.workflow import build_workflow
    from debussy.orchestrator.local import LocalWorkflowService

    config, composition_cls = load_yaml_pipeline(
        REPO_ROOT / "examples/reverse_etl/bigquery_to_mysql/composition.yaml",
        REPO_ROOT / "examples/environment.yaml",
    )
    try:
        plan = build_workflow(config, composition_cls, LocalWorkflowService())
        assert validate_plan(plan) == []
    finally:
        inject.clear()


@pytest.mark.parametrize(
    ("destination_type", "expected"),
    [
        ("MySQL", "mysql"),
        ("postgres", "postgresql"),
        ("sqlite", "sqlite"),
        ("sqlserver", "mssql"),
    ],
)
def test_destination_type_names_the_database(destination_type, expected):
    from debussy.pipeline.reverse_etl.composition.warehouse_to_rdbms import (
        destination_database,
    )

    assert destination_database(destination_type) == expected


def test_unknown_destination_types_are_an_error():
    from debussy.pipeline.reverse_etl.composition.warehouse_to_rdbms import (
        destination_database,
    )

    with pytest.raises(ValueError, match="Unsupported destination_type 'nosuchdb'"):
        destination_database("nosuchdb")
    with pytest.raises(ValueError, match="'rdbms' was MySQL in Debussy 1.x"):
        destination_database("rdbms")


def test_the_1x_composition_type_names_its_new_name():
    from debussy.core.config.loading import composition_classes

    with pytest.raises(ValueError, match="renamed to 'reverse_etl_warehouse_to_rdbms'"):
        composition_classes("reverse_etl_bigquery_to_mysql")


def test_the_sqlite_example_loads_into_sqlite_locally():
    import inject

    from debussy.core.config.loading import load_yaml_pipeline
    from debussy.core.contracts.workflow import build_workflow
    from debussy.orchestrator.local import LocalWorkflowService

    config, composition_cls = load_yaml_pipeline(
        REPO_ROOT / "examples/reverse_etl/bigquery_to_sqlite/composition.yaml",
        REPO_ROOT / "examples/environment.yaml",
    )
    try:
        plan = build_workflow(config, composition_cls, LocalWorkflowService())
    finally:
        inject.clear()
    assert validate_plan(plan) == []
    (task,) = [t for t in plan.tasks.values() if t.spec.action == "storage.to_rdbms"]
    assert task.spec.params["rdbms_type"] == "sqlite"
    assert task.spec.params["connection"] == "sqlite_reverse_etl"
    assert task.spec.params["table_name"] == "reverse_etl.films_per_actor"


def test_bigquery_timestamps_load_as_datetimes(destination):
    from datetime import datetime

    path, csv = destination
    csv.write_text(
        "id,loaded_at,note\n"
        "1,2026-12-04 15:42:37.709085 UTC,2026-12-04 15:42:37 UTC\n"
        "2,,not a timestamp\n"
    )
    frame = reverse_etl.read_csv(csv.read_bytes())
    assert reverse_etl.records(frame)[0]["loaded_at"] == datetime(
        2026, 12, 4, 15, 42, 37, 709085
    )
    assert reverse_etl.records(frame)[1]["loaded_at"] is None
    # A column with other text stays text.
    assert reverse_etl.records(frame)[0]["note"] == "2026-12-04 15:42:37 UTC"

    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE TABLE scores (id INTEGER PRIMARY KEY, loaded_at TIMESTAMP, note TEXT)"
        )
    storage_to_rdbms(str(csv), "scores", "env:DEST_DB")
    assert rows(path)[0][1] == "2026-12-04 15:42:37.709085"


def _parquet(path):
    """A Parquet file like a BigQuery export: a UTC timestamp, a NULL and an
    empty string."""
    from datetime import UTC, datetime

    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pa.table(
        {
            "id": pa.array([1, 2], pa.int64()),
            "name": pa.array(["", None], pa.string()),
            "loaded_at": pa.array(
                [datetime(2026, 12, 4, 15, 42, 37, 709085, tzinfo=UTC), None],
                pa.timestamp("us", tz="UTC"),
            ),
        }
    )
    pq.write_table(table, path, compression="snappy")
    return path


def test_parquet_keeps_types_and_tells_null_from_empty(destination):
    from datetime import datetime

    path, csv = destination
    parquet = _parquet(csv.with_suffix(".parquet"))
    frame = reverse_etl.read_frame(parquet.read_bytes(), "parquet")
    assert reverse_etl.records(frame) == [
        {"id": 1, "name": "", "loaded_at": datetime(2026, 12, 4, 15, 42, 37, 709085)},
        {"id": 2, "name": None, "loaded_at": None},
    ]
    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE TABLE scores (id INTEGER PRIMARY KEY, name TEXT, loaded_at TIMESTAMP)"
        )
    storage_to_rdbms(str(parquet), "scores", "env:DEST_DB", file_format="parquet")
    assert rows(path) == [(1, "", "2026-12-04 15:42:37.709085"), (2, None, None)]


def test_unknown_file_formats_are_an_error():
    with pytest.raises(ValueError, match="Unsupported file format 'avro'"):
        reverse_etl.read_frame(b"", "avro")


def test_parquet_output_exports_parquet_and_loads_it():
    import inject

    from debussy.core.config.composition import ConfigComposition
    from debussy.core.contracts.workflow import PWorkflowService
    from debussy.pipeline.reverse_etl.motif.warehouse_extract import extract_motif
    from debussy.pipeline.reverse_etl.movement_parameters import (
        output_factory,
    )
    from tests.resource.workflow_for_testing import WorkflowServiceForTesting

    inject.clear_and_configure(
        lambda binder: binder.bind(PWorkflowService, WorkflowServiceForTesting()).bind(
            ConfigComposition, object()
        )
    )
    try:
        output = output_factory({"format": "parquet", "file_name": "x.parquet"})
        motif = extract_motif(output, name="export", connection_id="gcp")
        motif.setup("p.d.t", "gs://b/x.parquet")
        (spec,) = motif.tasks()
        csv = extract_motif(
            output_factory(
                {"format": "CSV", "file_name": "x.csv", "field_delimiter": ";"}
            ),
            name="export",
            connection_id="gcp",
        )
        csv.setup("p.d.t", "gs://b/x.csv")
        (csv_spec,) = csv.tasks()
    finally:
        inject.clear()
    from debussy.provider.cloud.gcp.bigquery.warehouse import bigquery_request

    assert spec.action == "warehouse.extract"
    _, request = bigquery_request(spec.action, dict(spec.params))
    assert request["configuration"]["extract"] == {
        "sourceTable": {"projectId": "p", "datasetId": "d", "tableId": "t"},
        "destinationUris": ["gs://b/x.parquet"],
        "destinationFormat": "PARQUET",
        "compression": "SNAPPY",
    }
    _, csv_request = bigquery_request(csv_spec.action, dict(csv_spec.params))
    extract = csv_request["configuration"]["extract"]
    assert (extract["destinationFormat"], extract["fieldDelimiter"]) == ("CSV", ";")
    assert extract["printHeader"] is True
    assert "compression" not in extract


def test_the_examples_load_parquet():
    import inject

    from debussy.core.config.loading import load_yaml_pipeline
    from debussy.core.contracts.workflow import build_workflow
    from debussy.orchestrator.local import LocalWorkflowService

    for example in ("bigquery_to_sqlite", "bigquery_to_mysql"):
        config, composition_cls = load_yaml_pipeline(
            REPO_ROOT / f"examples/reverse_etl/{example}/composition.yaml",
            REPO_ROOT / "examples/environment.yaml",
        )
        try:
            plan = build_workflow(config, composition_cls, LocalWorkflowService())
        finally:
            inject.clear()
        (task,) = [
            t for t in plan.tasks.values() if t.spec.action == "storage.to_rdbms"
        ]
        assert task.spec.params["file_format"] == "parquet"
        assert task.spec.params["storage_file_uri"].endswith(".parquet")


def test_sharded_files_load_in_batches(destination):
    import pandas as pd

    path, csv = destination
    folder = csv.parent
    csv.unlink()
    for number in range(3):
        frame = pd.DataFrame(
            {"id": range(number * 5, number * 5 + 5), "name": [f"n{number}"] * 5}
        )
        frame.to_parquet(folder / f"data-{number:012d}.parquet")
    (folder / "other.parquet").write_bytes(b"not read")

    result = storage_to_rdbms(
        str(folder / "data-*.parquet"),
        "scores",
        "env:DEST_DB",
        rdbms_type="sqlite",
        file_format="parquet",
        batch_size=2,
    )

    assert result == {"rows": 15, "files": 3, "table": "scores"}
    assert [row[0] for row in rows(path)] == list(range(15))


def test_each_batch_is_its_own_transaction(destination, monkeypatch):
    path, csv = destination
    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE TABLE scores (id INTEGER PRIMARY KEY, name TEXT, score INT)"
        )
    calls = []
    upsert_frame = reverse_etl._upsert_frame

    def failing(engine, table, table_name, frame):
        calls.append(len(frame))
        if len(calls) == 2:
            raise RuntimeError("connection lost")
        return upsert_frame(engine, table, table_name, frame)

    monkeypatch.setattr(reverse_etl, "_upsert_frame", failing)
    with pytest.raises(RuntimeError):
        storage_to_rdbms(str(csv), "scores", "env:DEST_DB", batch_size=2)
    # The first batch was committed before the second failed.
    assert [row[0] for row in rows(path)] == [1, 2]


def test_csv_batches_keep_the_csv_rules(tmp_path):
    csv = tmp_path / "data.csv"
    csv.write_text(
        "id,name,at\n"
        "1,,2026-12-04 15:42:37 UTC\n"
        "2,NULL,2026-12-04 15:42:38.5 UTC\n"
        "3,c,2026-12-04 15:42:39 UTC\n"
    )
    frames = list(reverse_etl.iter_frames(str(csv), "csv", ",", batch_size=2))
    assert [len(frame) for frame in frames] == [2, 1]
    assert frames[0]["name"].isna().tolist() == [True, False]
    assert str(frames[0]["at"].dtype).startswith("datetime64")


def test_no_matching_files_load_nothing(destination):
    path, csv = destination
    result = storage_to_rdbms(
        str(csv.parent / "missing-*.csv"), "scores", "env:DEST_DB"
    )
    assert result == {"rows": 0, "files": 0, "table": "scores"}


@pytest.mark.parametrize("batch_size", [0, -1])
def test_batch_size_must_be_positive(batch_size):
    with pytest.raises(ValueError, match="batch_size"):
        reverse_etl.check_batch_size(batch_size)


@pytest.mark.parametrize(
    ("file_name", "expected"),
    [
        ("data.parquet", "data-*.parquet"),
        ("retl_data_{{ logical_date }}.csv", "retl_data_{{ logical_date }}-*.csv"),
        ("part-*.parquet", "part-*.parquet"),
        ("data", "data-*"),
        ("data_{{ ds.replace('-', '') }}", "data_{{ ds.replace('-', '') }}-*"),
    ],
)
def test_database_destinations_get_a_sharded_export(file_name, expected):
    from debussy.pipeline.reverse_etl.movement import sharded_file_name

    assert sharded_file_name(file_name) == expected


def test_the_motif_passes_batch_size():
    from tests.resource.workflow_for_testing import WorkflowServiceForTesting

    motif = StorageToRdbmsQueryMotif(
        name="to_db",
        connection="mysql_dev",
        destination_table="shop.scores",
        batch_size=1000,
        workflow_service=WorkflowServiceForTesting(),
        config=None,
    )
    motif.setup(storage_uri_prefix="gs://bucket/data-*.parquet")
    (spec,) = motif.tasks()
    assert spec.params["batch_size"] == 1000
