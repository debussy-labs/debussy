"""RDBMS ingestion with the pandas extraction engine (debussy.engine.pandas)."""

import hashlib
import json
import sqlite3
from datetime import UTC, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import inject
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from debussy.core.config.loading import load_yaml_pipeline
from debussy.core.contracts.tasks import RunContext
from debussy.core.contracts.workflow import build_workflow
from debussy.engine.pandas import rdbms
from debussy.orchestrator.local import LocalWorkflowService, run_plan, validate_plan
from debussy.pipeline.data_ingestion.config.rdbms import (
    ConfigRdbmsDataIngestion,
)
from debussy.pipeline.data_ingestion.motif.export_table import (
    column_types,
    spark_column_types,
)
from debussy.provider.cloud.gcp import storage as gcp_storage
from debussy.provider.cloud.gcp.bigquery import client as gcp_bigquery
from tests.fakes import FakeBigQuery

REPO_ROOT = Path(__file__).resolve().parents[2]
PIPELINE = (
    REPO_ROOT / "examples/data_ingestion/sqlite_sakila_ingestion/composition.yaml"
)
ENVIRONMENT = REPO_ROOT / "examples/environment.yaml"


@pytest.fixture
def sakila(tmp_path, monkeypatch):
    """A SQLite database with a film_actor table, and the connection secret
    the fixture pipeline reads."""
    path = tmp_path / "sakila.db"
    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE TABLE film_actor (actor_id INT, film_id INT, last_update TEXT)"
        )
        connection.executemany(
            "INSERT INTO film_actor VALUES (?, ?, ?)",
            [
                (1, 10, "2006-02-15 04:05:03"),
                (2, None, "2006-02-15 10:00:00"),
                (3, 30, "2006-02-16 00:00:00"),
            ],
        )
    monkeypatch.setenv("SQLITE_SAKILA_CONNECTION", json.dumps({"path": str(path)}))
    return path


def load_pipeline(monkeypatch):
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(REPO_ROOT))
    return load_yaml_pipeline(PIPELINE, ENVIRONMENT)


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
def test_engine_defaults_to_pandas_without_dataproc_config(monkeypatch):
    config, _ = load_pipeline(monkeypatch)
    assert config.extraction_engine == "pandas"
    assert config.dataproc_config is None


def test_serverless_example_runs_on_the_serverless_runner(monkeypatch):
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(REPO_ROOT))
    config, _ = load_yaml_pipeline(
        REPO_ROOT / "examples/data_ingestion/mysql_sakila_ingestion_serverless"
        "/composition.yaml",
        ENVIRONMENT,
    )
    assert config.extraction_engine == "spark"
    assert config.spark_runner() == "dataproc_serverless"


def test_engine_choice_is_checked(monkeypatch):
    config, _ = load_pipeline(monkeypatch)
    fields = {**config.__dict__, "extraction_engine": "beam"}
    with pytest.raises(ValueError, match="Invalid engine 'beam'"):
        ConfigRdbmsDataIngestion(**fields)
    # dataproc is the old name of the spark engine.
    fields["extraction_engine"] = "dataproc"
    assert ConfigRdbmsDataIngestion(**fields).extraction_engine == "spark"
    # pandas may be chosen even when Spark settings are present.
    fields.update(extraction_engine="pandas", spark_config={"options": {}})
    assert ConfigRdbmsDataIngestion(**fields).extraction_engine == "pandas"
    fields.update(spark_config={"cluster": "x"})
    with pytest.raises(ValueError, match="engine: unknown spark keys cluster"):
        ConfigRdbmsDataIngestion(**fields)


def test_old_dataproc_config_and_secret_manager_uri_still_work(monkeypatch):
    config, _ = load_pipeline(monkeypatch)
    fields = {
        **config.__dict__,
        "source_connection": None,
        "secret_manager_uri": "projects/p/secrets/s",
        "extraction_engine": None,
        "dataproc_config": {
            "type": "serverless",
            "pyspark_script": "gs://b/s.py",
            "subnet": "s",
        },
    }
    old = ConfigRdbmsDataIngestion(**fields)
    assert old.source_connection == "projects/p/secrets/s"
    assert old.extraction_engine == "spark"
    assert old.spark_runner() == "dataproc_serverless"
    assert old.spark_settings == {
        "options": {"subnet": "s"},
        "main_file_uri": "gs://b/s.py",
    }
    with pytest.raises(ValueError, match="secret_manager_uri is its old name"):
        ConfigRdbmsDataIngestion(**{**fields, "source_connection": "env:X"})
    with pytest.raises(ValueError, match="dataproc_config is its old form"):
        ConfigRdbmsDataIngestion(**{**fields, "spark_config": {}})


def plan_with(monkeypatch, **fields):
    config, composition_cls = load_pipeline(monkeypatch)
    config = ConfigRdbmsDataIngestion(**{**config.__dict__, **fields})
    try:
        return build_workflow(config, composition_cls, LocalWorkflowService())
    finally:
        inject.clear()


def extract_task(plan):
    return next(t for t in plan.tasks.values() if "rdbms_to_raw_vault" in t.id)


def test_every_source_type_runs_with_pandas(monkeypatch):
    for source_type in ("MySQL", "mssql", "postgresql", "sqlite", "oracle"):
        plan = plan_with(monkeypatch, source_type=source_type)
        assert extract_task(plan).spec.action == "rdbms.to_storage"


def test_spark_uses_the_jdbc_driver_of_the_source(monkeypatch):
    spark = {
        "extraction_engine": "spark",
        "spark_config": {"runner": "dataproc_serverless", "options": {"subnet": "s"}},
    }
    plan = plan_with(monkeypatch, source_type="MSSQL", **spark)
    rendered = json.dumps(
        [task.spec.params for task in plan.tasks.values()], default=str
    )
    assert "com.microsoft.sqlserver.jdbc.SQLServerDriver" in rendered
    assert (
        "jdbc:sqlserver://{host}:{jdbc_port|port};databaseName={database}{jdbc_options|}"
        in rendered
    )
    with pytest.raises(ValueError, match="no JDBC driver for 'nosuchdb'"):
        plan_with(monkeypatch, source_type="nosuchdb", **spark)


def test_spark_url_takes_the_database_from_the_credentials_not_the_source_name(
    monkeypatch,
):
    spark = {"extraction_engine": "spark", "spark_config": {"runner": "local"}}
    plan = plan_with(
        monkeypatch, source_type="postgresql", source_name="renamed_source", **spark
    )
    rendered = json.dumps(
        [task.spec.params for task in plan.tasks.values()], default=str
    )
    assert "/{database}{jdbc_options|}" in rendered
    assert "/renamed_source{jdbc_options" not in rendered


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------
def test_connection_url():
    url = rdbms.connection_url(
        "MySQL",
        {"host": "db", "port": "3306", "user": "u", "password": "p@ss"},
        "sakila",
    )
    assert url.drivername == "mysql+pymysql"
    assert (url.host, url.port, url.username, url.password, url.database) == (
        "db",
        3306,
        "u",
        "p@ss",
        "sakila",
    )

    url = rdbms.connection_url(
        "postgresql", {"host": "db", "database": "other", "driver": "x+y"}, "sakila"
    )
    assert (url.drivername, url.database, url.port) == ("x+y", "other", None)

    url = rdbms.connection_url("sqlite", {"path": "/data/s.db"}, "sakila")
    assert str(url) == "sqlite:////data/s.db"
    url = rdbms.connection_url("oracle", {"url": "sqlite://"}, "sakila")
    assert str(url) == "sqlite://"
    with pytest.raises(
        ValueError, match="No default driver for source_type 'nosuchdb'"
    ):
        rdbms.connection_url("nosuchdb", {}, "sakila")


# ---------------------------------------------------------------------------
# Transform and write
# ---------------------------------------------------------------------------
def md5(text):
    return hashlib.md5(text.encode()).hexdigest()


def test_hash_key_concatenates_non_null_values():
    frame = pd.DataFrame(
        {"id": [1, 2], "name": ["a", None], "at": ["2006-02-15 04:05:03", "x"]}
    )
    keys = rdbms.with_hash_key(frame)["_hash_key"].tolist()
    assert keys == [md5("1a2006-02-15 04:05:03"), md5("2x")]
    assert "_hash_key" not in frame


def test_hash_key_writes_values_as_spark_does():
    import pyarrow as pa

    frame = pd.DataFrame(
        {
            "id": pd.array([10, None], dtype=pd.ArrowDtype(pa.int64())),
            "flag": pd.array([True, None], dtype=pd.ArrowDtype(pa.bool_())),
            "plain": [False, True],
        }
    )
    keys = rdbms.with_hash_key(frame)["_hash_key"].tolist()
    assert keys == [md5("10truefalse"), md5("true")]


#: Rows of an id and a binary column, none of the first value being UTF-8 text.
BINARY_ROWS = [(1, b"\x00\x01\xfe\xff"), (2, None), (3, b"abc")]
BINARY_HASHES = [
    hashlib.md5(value).hexdigest() for value in (b"1\x00\x01\xfe\xff", b"2", b"3abc")
]


@pytest.mark.parametrize("convert", [bytes, bytearray, memoryview])
def test_binary_values_stay_binary_and_hash_as_their_bytes(convert):
    # Drivers return any of the three: psycopg2 returns memoryviews, for instance.
    rows = [(key, value and convert(value)) for key, value in BINARY_ROWS]
    frame = rdbms.to_frame(["id", "photo"], rows)
    table = pa.Table.from_pandas(frame, preserve_index=False)
    assert table.schema.types == [pa.int64(), pa.binary()]
    assert table["photo"].to_pylist() == [value for _, value in BINARY_ROWS]
    assert rdbms.with_hash_key(frame)["_hash_key"].tolist() == BINARY_HASHES


def test_hash_key_of_the_bytes_a_dbapi_reader_returned():
    # The Actian reader leaves binary columns as Python objects.
    frame = pd.DataFrame(BINARY_ROWS, columns=["id", "photo"])
    assert rdbms.with_hash_key(frame)["_hash_key"].tolist() == BINARY_HASHES


def test_to_frame_keeps_the_types_pandas_reads(tmp_path):
    query = "SELECT 1 AS i, 1.5 AS f, 'a' AS t, NULL AS n UNION ALL SELECT NULL, 2, 'b', NULL"
    with sqlite3.connect(tmp_path / "types.db") as connection:
        expected = pd.read_sql_query(query, connection, dtype_backend="pyarrow")
        pd.testing.assert_frame_equal(
            rdbms.read_connection(connection, query), expected
        )


def test_binary_columns_can_mix_values_and_repeat_names():
    frame = rdbms.to_frame(["a", "a"], [(b"\xfe", 1), ("text", 2), (7, 3)])
    assert frame.iloc[:, 0].tolist() == [b"\xfe", b"text", b"7"]
    assert frame.iloc[:, 1].tolist() == [1, 2, 3]


def test_rdbms_to_storage_extracts_a_query(sakila, tmp_path):
    result = rdbms.rdbms_to_storage(
        source_type="sqlite",
        connection="env:SQLITE_SAKILA_CONNECTION",
        database="sakila",
        query="SELECT * FROM film_actor WHERE last_update < '2006-02-16'",
        output_uri=str(tmp_path / "out"),
    )

    assert result == {"rows": 2, "path": str(tmp_path / "out/part-00000.parquet")}
    table = pq.read_table(result["path"]).to_pydict()
    assert table["actor_id"] == [1, 2]
    assert table["film_id"] == [10, None]  # an integer column with a null
    assert table["_hash_key"][0] == md5("1102006-02-15 04:05:03")
    assert table["_hash_key"][1] == md5("22006-02-15 10:00:00")


# ---------------------------------------------------------------------------
# The pipeline
# ---------------------------------------------------------------------------
def test_pandas_pipeline_plan(monkeypatch):
    config, composition_cls = load_pipeline(monkeypatch)
    plan = build_workflow(config, composition_cls, LocalWorkflowService())
    inject.clear()

    assert validate_plan(plan) == []
    extract = next(
        t for t in plan.tasks.values() if t.id.endswith("rdbms_to_raw_vault")
    )
    assert extract.spec.action == "rdbms.to_storage"
    assert extract.spec.templated == {"query", "output_uri"}
    assert extract.spec.params["file_format"] == "parquet"
    assert extract.spec.params["output_uri"].startswith(
        "gs://my-raw-vault-bucket/sqlite/sakila/film_actor/_load_flag=incr"
    )
    assert not any(
        "dataproc" in task.spec.action
        for task in plan.tasks.values()
        if isinstance(task.spec.action, str)
    )


def test_run_the_pandas_pipeline_end_to_end(sakila, monkeypatch):
    pytest.importorskip("google.cloud.bigquery")
    clients, uploads = [], []
    monkeypatch.setattr(
        gcp_bigquery,
        "bigquery_client",
        lambda gcp_conn_id=None, project=None, location=None: (
            clients.append(FakeBigQuery(project or "proj", location)) or clients[-1]
        ),
    )
    monkeypatch.setattr(
        gcp_storage,
        "replace_prefix",
        lambda uri, file_name, data, gcp_conn_id: uploads.append((data, uri)) or uri,
    )
    config, composition_cls = load_pipeline(monkeypatch)
    plan = build_workflow(config, composition_cls, LocalWorkflowService())
    inject.clear()

    run = run_plan(
        plan,
        RunContext(
            logical_date=datetime(2006, 2, 15),
            data_interval_end=datetime(2006, 2, 16),
        ),
    )

    assert run.succeeded, [task.error for task in run.tasks]
    extract = next(t for t in run.tasks if t.task_id.endswith("rdbms_to_raw_vault"))
    assert extract.result["rows"] == 2  # only the rows of 2006-02-15
    [(data, uri)] = uploads
    assert uri.startswith(
        "gs://my-raw-vault-bucket/sqlite/sakila/film_actor/"
        "_load_flag=incr/_ts_window_start=2006-02-15 00:00:00/"
        "_ts_window_end=2006-02-16 00:00:00/_ts_logical=2006-02-15 00:00:00+0000/"
        "_ts_ingestion="
    )
    jobs = [job for client in clients for job in client.jobs]
    assert [next(iter(job)) for job in jobs] == ["load"]


def test_cast_columns_gives_text_the_types_of_the_table():
    frame = pd.DataFrame(
        {
            "id": ["1", "2"],
            "at": ["2006-02-15 04:05:03", "2006-02-16 00:00:00"],
            "day": ["2006-02-15", "2006-02-16"],
            "kept": ["a", "b"],
        }
    )
    cast = rdbms.cast_columns(
        frame,
        {
            "id": "BIGINT",
            "at": "TIMESTAMP WITH TIME ZONE",
            "day": "DATE",
            "missing": "VARCHAR",
        },
    )
    table = pa.Table.from_pandas(cast, preserve_index=False)
    assert table.schema.field("id").type == pa.int64()
    assert table.schema.field("at").type == pa.timestamp("us", tz="UTC")
    assert table.schema.field("day").type == pa.date32()
    assert cast["kept"].tolist() == ["a", "b"]  # not in column_types: untouched
    assert table.column("at")[0].as_py() == datetime(2006, 2, 15, 4, 5, 3, tzinfo=UTC)


def test_cast_columns_covers_decimals_bytes_and_times():
    frame = pd.DataFrame(
        {
            "price": [Decimal("4.990"), None],
            "ratio": [0.1 + 0.2, None],
            "small": [5, 6],
            "blob": [b"x", None],
            "text_blob": ["Trailers", None],
            "at": [timedelta(hours=1, minutes=2), None],
            "big": [Decimal("1.5"), None],
            "doc": ['{"a": 1}', None],
        }
    )
    cast = rdbms.cast_columns(
        frame,
        {
            "price": "DECIMAL(10, 2)",
            "ratio": "DECIMAL(10, 2)",
            "small": "SMALLINT",
            "blob": "VARBINARY",
            "text_blob": "VARBINARY",
            "at": "TIME",
            "big": "DECIMAL(76, 38)",
            "doc": "JSON",
        },
    )
    table = pa.Table.from_pandas(cast, preserve_index=False)
    assert table.schema.field("price").type == pa.decimal128(10, 2)
    assert table.schema.field("small").type == pa.int16()
    assert table.schema.field("at").type == pa.time64("us")
    assert table.to_pylist()[0] == {
        "price": Decimal("4.99"),
        "ratio": Decimal("0.30"),
        "small": 5,
        "blob": b"x",
        "text_blob": b"Trailers",
        "at": time(1, 2),
        "big": Decimal("1.5"),
        "doc": '{"a": 1}',
    }
    assert table.to_pylist()[1]["at"] is None


@pytest.mark.parametrize(
    ("value", "kind"),
    [
        (Decimal("1.239"), "DECIMAL(10, 2)"),
        ("1.239", "DECIMAL(10, 2)"),
        (Decimal("12345"), "DECIMAL(4, 0)"),
        (70000, "SMALLINT"),
    ],
)
def test_cast_columns_refuses_a_value_that_does_not_fit(value, kind):
    frame = pd.DataFrame({"a": pd.Series([value], dtype=object)})
    with pytest.raises(ValueError, match="Column a: a value does not fit in"):
        rdbms.cast_columns(frame, {"a": kind})


@pytest.mark.parametrize(
    ("column", "kind", "expected"),
    [
        (
            pd.Series([99_999_999, -99_999_999], dtype="int64"),
            "DECIMAL(10, 2)",
            [Decimal("99999999.00"), Decimal("-99999999.00")],
        ),
        (
            pd.Series([20, None], dtype=pd.ArrowDtype(pa.int64())),
            "DECIMAL(38, 20)",
            [Decimal("20"), None],
        ),
        (
            pd.Series([2**63, None], dtype=pd.ArrowDtype(pa.uint64())),
            "DECIMAL(38, 19)",
            [Decimal(2**63), None],
        ),
        (
            pd.Series([20, None], dtype="Int64"),
            "DECIMAL(10, 2)",
            [Decimal("20.00"), None],
        ),
    ],
)
def test_cast_integer_columns_to_decimal_checks_values(column, kind, expected):
    frame = pd.DataFrame({"a": column})
    cast = rdbms.cast_columns(frame, {"a": kind})
    table = pa.Table.from_pandas(cast, preserve_index=False)
    assert table.schema.field("a").type == rdbms.arrow_type_of(kind)
    assert table["a"].to_pylist() == expected


@pytest.mark.parametrize("value", [100_000_000, -100_000_000])
def test_cast_integer_columns_to_decimal_still_rejects_overflow(value):
    frame = pd.DataFrame({"a": pd.Series([value, None], dtype="Int64")})
    with pytest.raises(ValueError, match=r"Column a: a value does not fit in DECIMAL"):
        rdbms.cast_columns(frame, {"a": "DECIMAL(10, 2)"})


def test_cast_columns_keeps_times_and_leaves_arrays():
    frame = pd.DataFrame({"at": [time(1, 2)], "tags": [["a"]]})
    cast = rdbms.cast_columns(frame, {"at": "TIME", "tags": "VARCHAR ARRAY"})
    assert cast.to_dict("records") == [{"at": time(1, 2), "tags": ["a"]}]


@pytest.mark.parametrize(
    "value", ["09:30:15", time(9, 30, 15), timedelta(hours=9, minutes=30, seconds=15)]
)
def test_a_time_of_day_in_a_timestamp_is_on_the_epoch(value):
    frame = pd.DataFrame({"at": pd.Series([value, None], dtype=object)})
    cast = rdbms.cast_columns(frame, {"at": "TIMESTAMP"})
    assert pa.Table.from_pandas(cast)["at"].to_pylist() == [
        datetime(1970, 1, 1, 9, 30, 15),
        None,
    ]


def test_the_files_of_actian_hold_times_as_timestamps():
    fields = [
        SimpleNamespace(name="opens_at", type="TIME(3)", mode="NULLABLE"),
        SimpleNamespace(name="born", type="DATE", mode="NULLABLE"),
    ]
    movement = SimpleNamespace(
        raw_table_definition=SimpleNamespace(schema=SimpleNamespace(fields=fields))
    )

    def types_for(warehouse):
        return column_types(movement, SimpleNamespace(warehouse=warehouse))

    declared = {"opens_at": "TIME(3)", "born": "DATE"}
    assert types_for(None) == declared
    assert types_for(SimpleNamespace(type="bigquery")) == declared
    assert types_for(SimpleNamespace(type="actian")) == {
        "opens_at": "TIMESTAMP",
        "born": "DATE",
    }


@pytest.mark.parametrize(
    ("warehouse", "timestamp", "time_of_day"),
    [
        ("actian", "TIMESTAMP(7)", "TIME(7)"),
        ("duckdb", "TIMESTAMP", "TIME"),
        ("bigquery", "TIMESTAMP", "TIME"),
    ],
)
def test_the_files_have_the_digits_the_warehouse_keeps(
    warehouse, timestamp, time_of_day
):
    fields = [
        SimpleNamespace(name="at", type="TIMESTAMP(7)", mode="NULLABLE"),
        SimpleNamespace(name="opens_at", type="TIME(7)", mode="NULLABLE"),
    ]
    movement = SimpleNamespace(
        raw_table_definition=SimpleNamespace(schema=SimpleNamespace(fields=fields))
    )
    environment = SimpleNamespace(warehouse=SimpleNamespace(type=warehouse))
    assert column_types(movement, environment) == {
        "at": timestamp,
        "opens_at": time_of_day,
    }


@pytest.mark.parametrize(
    ("value", "kind", "text"),
    [
        ("2024-01-31 12:00:00.1234567", "TIMESTAMP(7)", "2024-01-31 12:00:00.1234567"),
        ("2024-01-31T12:00:00.1234567", "TIMESTAMP(7)", "2024-01-31 12:00:00.1234567"),
        ("9999-12-31 00:00:00.0000000", "TIMESTAMP(7)", "9999-12-31 00:00:00.0000000"),
        ("9999-12-31", "TIMESTAMP(7)", "9999-12-31 00:00:00"),
        ("12:00:00.1234567", "TIME(7)", "12:00:00.1234567"),
        (
            "2024-01-31 12:00:00.1234567 -03:00",
            "TIMESTAMP(7) WITH TIME ZONE",
            "2024-01-31 12:00:00.1234567-03:00",
        ),
        (
            "2024-01-31T12:00:00.1234567Z",
            "TIMESTAMP(7) WITH TIME ZONE",
            "2024-01-31 12:00:00.1234567+00:00",
        ),
        (
            "2024-01-31 12:00:00.1234567",
            "TIMESTAMP(7) WITH TIME ZONE",
            "2024-01-31 12:00:00.1234567+00:00",
        ),
    ],
)
def test_a_time_finer_than_microseconds_is_text(value, kind, text, caplog):
    frame = pd.DataFrame({"at": pd.Series([value, None], dtype=object)})
    cast = pa.Table.from_pandas(rdbms.cast_columns(frame, {"at": kind}))
    assert pa.types.is_string(cast.schema.field("at").type) or pa.types.is_large_string(
        cast.schema.field("at").type
    )
    assert cast["at"].to_pylist() == [text, None]
    assert not caplog.records


@pytest.mark.parametrize(
    ("value", "kind", "text"),
    [
        (datetime(9999, 12, 31), "TIMESTAMP(7)", "9999-12-31 00:00:00"),
        (time(9, 30, 0, 5), "TIME(7)", "09:30:00.000005"),
        (timedelta(hours=9), "TIME(7)", "09:00:00"),
        (
            datetime(2024, 1, 31, 12, tzinfo=UTC),
            "TIMESTAMP(7) WITH TIME ZONE",
            "2024-01-31 12:00:00+00:00",
        ),
    ],
)
def test_a_driver_that_returns_microseconds_is_a_warning(value, kind, text, caplog):
    frame = pd.DataFrame({"at": pd.Series([value], dtype=object)})
    cast = rdbms.cast_columns(frame, {"at": kind})
    assert list(cast["at"]) == [text]
    assert "Column at is declared as" in caplog.text


def test_the_digits_a_type_does_not_hold_are_dropped_with_a_warning(caplog):
    frame = pd.DataFrame(
        {
            "at": ["2024-01-31 12:00:00.1234567", "9999-12-31 00:00:00.0000000"],
            "opens_at": ["12:00:00.1234560", "13:00:00.0000000"],
            "exact": ["2024-01-31 12:00:00.123456789", "2024-01-31 12:00:00.1"],
        }
    )
    types = {"at": "TIMESTAMP", "opens_at": "TIME", "exact": "TIMESTAMP(7)"}
    cast = pa.Table.from_pandas(rdbms.cast_columns(frame, types))
    assert cast["at"].to_pylist() == [
        datetime(2024, 1, 31, 12, 0, 0, 123456),
        datetime(9999, 12, 31),
    ]
    assert cast["opens_at"].to_pylist() == [time(12, 0, 0, 123456), time(13)]
    assert cast["exact"].to_pylist()[0] == "2024-01-31 12:00:00.1234567"
    # Only the digits that are not zero are lost.
    assert [record.getMessage()[:20] for record in caplog.records] == [
        "Column at: 1 values ",
        "Column exact: 1 valu",
    ]


@pytest.mark.parametrize("as_text", [True, False])
def test_times_with_and_without_a_fraction_go_in_one_column(as_text):
    """SQL Server's driver returns each time with its own offset, which pandas reads as
    text without the fraction when it is zero."""
    values = [
        datetime(2024, 1, 31, 12, 0, 0, 123456, timezone(timedelta(hours=-3))),
        datetime(9999, 12, 31, tzinfo=UTC),
        None,
    ]
    if as_text:
        values = [value and str(value) for value in values]
    frame = rdbms.to_frame(["at"], [(value,) for value in values])
    cast = rdbms.cast_columns(frame, {"at": "TIMESTAMP WITH TIME ZONE"})
    assert pa.Table.from_pandas(cast)["at"].to_pylist() == [
        datetime(2024, 1, 31, 15, 0, 0, 123456, UTC),
        datetime(9999, 12, 31, tzinfo=UTC),
        None,
    ]


def test_a_driver_that_returns_datetimes_has_no_digits_to_drop(caplog):
    value = datetime(2024, 1, 31, 12, 0, 0, 123456)
    frame = pd.DataFrame({"at": pd.Series([value], dtype="datetime64[us]")})
    cast = pa.Table.from_pandas(rdbms.cast_columns(frame, {"at": "TIMESTAMP"}))
    assert cast["at"].to_pylist() == [value]
    assert not caplog.records


def test_a_database_reads_its_exact_times_its_own_way(monkeypatch):
    asked = []

    def exact_times(execute, query, columns):
        asked.append((execute("SELECT 5"), columns))
        return "SELECT '2024-01-31 12:00:00.1234567' AS at"

    entry = SimpleNamespace(exact_times=exact_times, READ_ONLY_SESSION="SELECT 1")
    monkeypatch.setattr(rdbms.rdbms_routing, "find", lambda name: entry)
    types = {"at": "TIMESTAMP(7)", "id": "BIGINT"}
    by_url = rdbms.read_query("sqlite://", "SELECT 0 AS at", column_types=types)
    with sqlite3.connect(":memory:") as connection:
        by_hook = rdbms.read_connection(connection, "SELECT 0 AS at", "x", types)
    for frame in (by_url, by_hook):
        assert list(frame["at"]) == ["2024-01-31 12:00:00.1234567"]
    assert [columns for _, columns in asked] == [{"at"}, {"at"}]
    assert [tuple(rows[0]) for rows, _ in asked] == [(5,), (5,)]


@pytest.mark.parametrize(
    ("warehouse", "opens_at", "exact"),
    [("actian", "TIME AS TIMESTAMP", "TIME(7)"), ("duckdb", "TIME", "TIME")],
)
def test_the_spark_job_knows_the_times_of_day(warehouse, opens_at, exact):
    fields = [
        SimpleNamespace(name="opens_at", type="TIME(3)", mode="NULLABLE"),
        SimpleNamespace(name="exact", type="TIME(7)", mode="NULLABLE"),
        SimpleNamespace(name="seen_at", type="TIMESTAMP", mode="NULLABLE"),
        SimpleNamespace(name="tags", type="TIME", mode="REPEATED"),
    ]
    movement = SimpleNamespace(
        raw_table_definition=SimpleNamespace(schema=SimpleNamespace(fields=fields))
    )
    environment = SimpleNamespace(warehouse=SimpleNamespace(type=warehouse))
    assert spark_column_types(movement, environment) == {
        "opens_at": opens_at,
        "exact": exact,
        "seen_at": "timestamp_ntz",
    }
    no_table = SimpleNamespace(raw_table_definition=None)
    assert spark_column_types(no_table, environment) == {}


def test_a_duration_over_a_day_is_not_a_time():
    frame = pd.DataFrame({"a": [timedelta(hours=30)]})
    with pytest.raises(ValueError, match="not a time of day"):
        rdbms.cast_columns(frame, {"a": "TIME"})


def test_rdbms_to_storage_casts_whole_decimal_values_from_sqlite(tmp_path, monkeypatch):
    source = tmp_path / "shop.db"
    with sqlite3.connect(source) as connection:
        connection.executescript(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, total DECIMAL(10, 2));"
            "INSERT INTO orders VALUES (1, 20), (2, 35), (3, NULL);"
        )
    monkeypatch.setenv("SQLITE_SHOP_CONNECTION", json.dumps({"path": str(source)}))
    result = rdbms.rdbms_to_storage(
        source_type="sqlite",
        connection="env:SQLITE_SHOP_CONNECTION",
        database="shop",
        query="SELECT * FROM orders ORDER BY id",
        output_uri=str(tmp_path / "out"),
        column_types={"id": "BIGINT", "total": "DECIMAL(10, 2)"},
        type_system="iso",
    )

    table = pq.read_table(result["path"])
    assert table.schema.field("total").type == pa.decimal128(10, 2)
    assert table["total"].to_pylist() == [Decimal("20.00"), Decimal("35.00"), None]
    assert table["_hash_key"].to_pylist() == [md5("120"), md5("235"), md5("3")]


def test_rdbms_to_storage_writes_the_types_of_the_table(sakila, tmp_path):
    result = rdbms.rdbms_to_storage(
        source_type="sqlite",
        connection="env:SQLITE_SAKILA_CONNECTION",
        database="sakila",
        query="SELECT * FROM film_actor WHERE last_update < '2006-02-16'",
        output_uri=str(tmp_path / "out"),
        column_types={"actor_id": "BIGINT", "last_update": "TIMESTAMP WITH TIME ZONE"},
        type_system="iso",
    )

    schema = pq.read_schema(result["path"])
    assert schema.field("last_update").type == pa.timestamp("us", tz="UTC")
    table = pq.read_table(result["path"]).to_pydict()
    # the hash key is computed from the values as the source returned them
    assert table["_hash_key"][0] == md5("1102006-02-15 04:05:03")


def test_the_pandas_motif_passes_the_types_of_the_raw_table(monkeypatch):
    config, composition_cls = load_pipeline(monkeypatch)
    plan = build_workflow(config, composition_cls, LocalWorkflowService())
    inject.clear()
    extract = next(
        t for t in plan.tasks.values() if t.id.endswith("rdbms_to_raw_vault")
    )
    assert extract.spec.params["column_types"]["last_update"] == (
        "TIMESTAMP WITH TIME ZONE"
    )
    assert extract.spec.params["column_types"]["actor_id"] == "BIGINT"
    assert extract.spec.params["type_system"] == "iso"


def test_the_load_job_keeps_hash_key_and_leaves_out_the_hive_columns(monkeypatch):
    config, composition_cls = load_pipeline(monkeypatch)
    plan = build_workflow(config, composition_cls, LocalWorkflowService())
    inject.clear()
    load = next(
        t for t in plan.tasks.values() if t.id.endswith("load_raw_vault_to_raw_table")
    )
    assert load.spec.action == "warehouse.load"
    fields = load.spec.params["columns"]
    # _hash_key is a column of the Parquet file; _load_flag and _ts_* come from
    # the Hive partition path
    assert [f["name"] for f in fields] == [
        "actor_id",
        "film_id",
        "last_update",
        "_hash_key",
    ]


def test_the_local_orchestrator_runs_rdbms_to_storage():
    from debussy.orchestrator.local.actions import actions

    assert actions.resolve("rdbms.to_storage") is rdbms.rdbms_to_storage


def test_a_connection_id_reads_its_variable(sakila, tmp_path, monkeypatch):
    import os

    monkeypatch.setenv(
        "DEBUSSY__CONNECTION__SAKILA_DEV", os.environ["SQLITE_SAKILA_CONNECTION"]
    )
    result = rdbms.rdbms_to_storage(
        source_type="sqlite",
        connection="sakila_dev",
        database="sakila",
        query="SELECT * FROM film_actor",
        output_uri=str(tmp_path / "out"),
    )
    assert result["rows"] == 3


def test_file_formats_name_the_file_and_the_serializer():
    assert rdbms.file_writer("PARQUET") == ("part-00000.parquet", rdbms.to_parquet)
    with pytest.raises(ValueError, match="supported: parquet"):
        rdbms.file_writer("delta")
