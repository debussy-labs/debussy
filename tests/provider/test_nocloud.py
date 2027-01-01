"""Running pipelines with no cloud (debussy.provider.cloud.nocloud): a local
directory for Cloud Storage and DuckDB for BigQuery."""

import json
import sqlite3
from decimal import Decimal
from importlib import import_module
from pathlib import Path
from shutil import copytree

import pytest

from debussy.core.contracts.actions import warehouse as core_warehouse
from debussy.core.local import system_path
from debussy.interface.cli import main
from debussy.orchestrator.local import actions
from debussy.provider.cloud import nocloud
from debussy.provider.cloud.gcp import bigquery
from debussy.provider.cloud.nocloud.duckdb import warehouse
from debussy.routing import warehouse as warehouses

duckdb = pytest.importorskip("duckdb")

REPO_ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = REPO_ROOT / "examples/data_ingestion/sqlite_sakila_ingestion"

COLUMNS = [
    {"name": "id", "type": "INT64", "description": "Row number"},
    {"name": "ts", "type": "TIMESTAMP"},
    {"name": "tags", "type": "STRING", "mode": "REPEATED"},
]
DAILY = {"type": "DAY", "field": "ts"}


@pytest.fixture
def lake(tmp_path, monkeypatch):
    monkeypatch.setenv(nocloud.STORAGE_ROOT_VARIABLE, str(tmp_path / "lake"))
    monkeypatch.setenv(nocloud.WAREHOUSE_VARIABLE, str(tmp_path / "dw.duckdb"))
    monkeypatch.delenv("DEBUSSY__CATALOG", raising=False)
    return tmp_path


def query(sql):
    with warehouse.connect() as connection:
        return connection.execute(sql).fetchall()


def write_parquet(root, relative, rows):
    import pandas as pd

    # As the storage writes it: Windows has no colon in a name.
    path = Path(system_path(str(root / "lake" / relative)))
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_parquet(path, index=False)


def test_settings(lake, monkeypatch):
    assert nocloud.local_uri("gs://b/x/y") == str(lake / "lake/b/x/y")
    assert nocloud.local_uri("/data/x") == "/data/x"
    assert nocloud.local_uri("s3://b/x") == str(lake / "lake/b/x")  # any scheme
    monkeypatch.delenv(nocloud.STORAGE_ROOT_VARIABLE)
    assert nocloud.local_uri("gs://b/x") == "gs://b/x"
    assert nocloud.warehouse_path() == lake / "dw.duckdb"


def test_warehouse_type(monkeypatch):
    monkeypatch.delenv(nocloud.WAREHOUSE_VARIABLE, raising=False)
    monkeypatch.delenv(core_warehouse.WAREHOUSE_TYPE_VARIABLE, raising=False)
    assert warehouses.configured_warehouse() is None
    monkeypatch.setenv(core_warehouse.WAREHOUSE_TYPE_VARIABLE, "BigQuery")
    assert core_warehouse.configured_warehouse() == "bigquery"
    monkeypatch.setenv(nocloud.WAREHOUSE_VARIABLE, "dw.duckdb")  # --warehouse wins
    assert warehouses.configured_warehouse() == "duckdb"
    assert core_warehouse.configured_warehouse() == "bigquery"
    monkeypatch.delenv(nocloud.WAREHOUSE_VARIABLE)
    monkeypatch.setenv(core_warehouse.WAREHOUSE_TYPE_VARIABLE, "snowflake")
    assert warehouses.configured_warehouse() == "snowflake"
    with pytest.raises(
        ValueError, match=r"the warehouses are \['actian', 'bigquery', 'duckdb'\]"
    ):
        actions.resolve("warehouse.query")(sql="SELECT 1")


def test_a_local_run_without_a_warehouse_uses_duckdb(tmp_path, monkeypatch, caplog):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv(nocloud.WAREHOUSE_VARIABLE, raising=False)
    monkeypatch.delenv(core_warehouse.WAREHOUSE_TYPE_VARIABLE, raising=False)
    monkeypatch.setenv(nocloud.STORAGE_ROOT_VARIABLE, "")  # restored after the test
    monkeypatch.delenv(nocloud.STORAGE_ROOT_VARIABLE)
    monkeypatch.setattr(warehouses, "_warned", False)
    with caplog.at_level("WARNING", logger="debussy.routing.warehouse"):
        assert warehouses.local_warehouse() == "duckdb"
        assert warehouses.local_warehouse() == "duckdb"
    (record,) = caplog.records  # once per process
    assert record.getMessage() == (
        "No warehouse configured: using the local DuckDB file "
        f"{Path('.debussy/local/data/warehouse.duckdb')} and the storage folder "
        f"{Path('.debussy/local/data/storage')}. Set the environment's warehouse to one of: "
        "actian, bigquery, duckdb."
    )
    assert nocloud.storage_root() == tmp_path / ".debussy/local/data/storage"
    actions.resolve("warehouse.query")(sql="SELECT 1")
    assert (tmp_path / ".debussy/local/data/warehouse.duckdb").exists()


def test_airflow_needs_a_configured_warehouse(monkeypatch):
    monkeypatch.delenv(nocloud.WAREHOUSE_VARIABLE, raising=False)
    monkeypatch.delenv(core_warehouse.WAREHOUSE_TYPE_VARIABLE, raising=False)
    with pytest.raises(
        ValueError,
        match=(
            r"^No warehouse configured: set the environment's warehouse to one of: "
            r"actian, bigquery, duckdb\.$"
        ),
    ):
        warehouses.airflow_warehouse()
    monkeypatch.setenv(core_warehouse.WAREHOUSE_TYPE_VARIABLE, "duckdb")
    assert warehouses.airflow_warehouse() == "duckdb"


def test_the_providers_declare_their_warehouses():
    assert warehouses.registered() == {
        "actian": "debussy.provider.platform.actian.data_platform.warehouse",
        "bigquery": "debussy.provider.cloud.gcp.bigquery.warehouse",
        "duckdb": "debussy.provider.cloud.nocloud.duckdb.warehouse",
    }
    for name in warehouses.registered():
        module = warehouses.implementation(name)
        for action in core_warehouse.ACTIONS:
            assert callable(getattr(module, action.partition(".")[2]))


def test_column_types():
    for iso, native in {
        "VARCHAR(20)": "VARCHAR",
        "VARBINARY": "BLOB",
        "SMALLINT": "SMALLINT",
        "DECIMAL(10, 2)": "DECIMAL(10, 2)",
        "TIMESTAMP": "TIMESTAMP",
        "TIMESTAMP(3) WITH TIME ZONE": "TIMESTAMPTZ",
        "JSON": "JSON",
        "GEOGRAPHY": "VARCHAR",
    }.items():
        assert warehouse.column_type({"type": iso}) == native
    assert warehouse.column_type({"type": "BIGINT", "mode": "REPEATED"}) == "BIGINT[]"
    record = {
        "type": "ROW",
        "fields": [{"name": "x", "type": "VARCHAR"}, {"name": "y", "type": "DATE"}],
    }
    assert warehouse.column_type(record) == 'STRUCT("x" VARCHAR, "y" DATE)'
    with pytest.raises(ValueError, match=r"Column a: .*DECIMAL\(38, 20\)"):
        warehouse.column_type({"name": "a", "type": "DECIMAL(76, 38)"})


@pytest.mark.parametrize(
    ("package", "name", "native"),
    [
        ("nocloud.duckdb", "DuckDB", "TIMESTAMP"),
        ("gcp.bigquery", "BigQuery", "DATETIME"),
    ],
)
def test_the_digits_a_warehouse_does_not_hold_are_a_warning(
    package, name, native, caplog
):
    types = import_module(f"debussy.provider.cloud.{package}.types")
    column = {"name": "at", "type": "TIMESTAMP(7)"}
    if name == "DuckDB":
        assert types.column_type(column) == native
    else:
        assert types.field(column)["type"] == native
    assert (
        f"Column at: TIMESTAMP(7) has 7 digits of fractional seconds, and {name}"
        in (caplog.text)
    )


def test_every_type_duckdb_takes_creates_a_column(lake):
    columns = [
        {"name": f"c{n}", "type": iso}
        for n, iso in enumerate(
            [
                "CHAR(3)",
                "BINARY(3)",
                "INTEGER",
                "REAL",
                "BOOLEAN",
                "DECIMAL(38, 20)",
                "DATE",
                "TIME(3)",
                "TIMESTAMP",
                "TIMESTAMP WITH TIME ZONE",
                "INTERVAL DAY TO SECOND",
                "JSON",
                "GEOGRAPHY",
            ]
        )
    ]
    warehouse.create_table("p.raw.types", columns, type_system="iso")
    assert query("SELECT count(*) FROM raw.types") == [(0,)]


def test_create_and_update_tables(lake):
    table = "proj.raw.t"
    assert warehouse.create_table(table, COLUMNS, DAILY) == "raw.t"
    assert warehouse.create_table(table, COLUMNS, DAILY) == "raw.t"  # kept
    with pytest.raises(ValueError, match="already exists"):
        warehouse.create_table(table, COLUMNS, if_exists="fail")

    extra = {"name": "note", "type": "STRING", "fields": None}
    warehouse.update_table(table, COLUMNS + [extra], DAILY)

    columns = query(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_name = 't' ORDER BY ordinal_position"
    )
    assert columns == [
        ("id", "BIGINT"),
        ("ts", "TIMESTAMP WITH TIME ZONE"),
        ("tags", "VARCHAR[]"),
        ("note", "VARCHAR"),
    ]
    with pytest.raises(ValueError, match="raw.missing does not exist"):
        warehouse.update_table("proj.raw.missing", COLUMNS)


def test_table_and_column_descriptions(lake):
    table = "p.raw.orders"
    comments = "SELECT comment FROM duckdb_tables() WHERE table_name='orders'"
    fields = (
        "SELECT comment FROM duckdb_columns() "
        "WHERE table_name='orders' ORDER BY column_index"
    )
    amount = {"name": 'sale"amount', "type": "INTEGER", "description": "Order's total"}
    warehouse.create_table(
        table, [amount], type_system="iso", description="Today's orders"
    )
    assert query(comments) == [("Today's orders",)]
    assert query(fields) == [("Order's total",)]
    warehouse.create_table(
        table, [amount], type_system="iso", description="Not applied"
    )
    assert query(comments) == [("Today's orders",)]

    updated = [
        {**amount, "description": "In cents"},
        {"name": "unit", "type": "VARCHAR", "description": "€ or $"},
    ]
    warehouse.update_table(table, updated, type_system="iso", description="Paid orders")
    warehouse.update_table(
        table, [{**amount, "description": ""}], type_system="iso", description="  "
    )
    assert query(comments) == [("Paid orders",)]
    assert query(fields) == [("In cents",), ("€ or $",)]


def test_an_unsupported_comment_does_not_stop_a_load(lake, caplog):
    # A view over a file only has the columns of that file.
    write_parquet(lake, "b/e/part.parquet", {"id": [1]})
    warehouse.create_table(
        "p.raw.e",
        [{"name": "missing", "type": "INTEGER", "description": "internal note"}],
        type_system="iso",
        description="View of the data",
        external={"source_uri_prefix": "gs://b/e"},
    )
    assert "comment" in caplog.text
    assert "internal note" not in caplog.text
    assert query("SELECT id FROM raw.e") == [(1,)]
    assert query("SELECT comment FROM duckdb_views() WHERE view_name='e'") == [
        ("View of the data",)
    ]


def test_an_external_table_is_a_view_over_the_files(lake):
    write_parquet(lake, "b/e/_load_flag=full/part.parquet", {"id": [1, 2]})
    external = {"source_uri_prefix": "gs://b/e", "hive_partitioning": True}
    warehouse.create_table("p.raw.e", external=external, if_exists="ignore")
    write_parquet(lake, "b/e/_load_flag=incr/part.parquet", {"id": [3]})
    assert query("SELECT id, _load_flag FROM raw.e ORDER BY id") == [
        (1, "full"),
        (2, "full"),
        (3, "incr"),
    ]


def test_the_warehouse_actions_run_on_duckdb_or_bigquery(lake, monkeypatch):
    create_table = actions.resolve("warehouse.create_table")
    assert create_table(table="p.raw.t", columns=COLUMNS, partitioning=DAILY)
    assert query("SELECT count(*) FROM raw.t") == [(0,)]

    calls = []
    monkeypatch.setattr(bigquery, "create_table", lambda **params: calls.append(params))
    monkeypatch.delenv(nocloud.WAREHOUSE_VARIABLE)
    monkeypatch.setenv(core_warehouse.WAREHOUSE_TYPE_VARIABLE, "bigquery")
    create_table(table="p.raw.t", columns=COLUMNS[:1])
    assert calls == [
        {
            "project_id": "p",
            "dataset_id": "raw",
            "table_id": "t",
            "table_resource": {"schema": {"fields": COLUMNS[:1]}},
            "gcp_conn_id": "google_cloud_default",
            "if_exists": "log",
        }
    ]


def load(table, uri, write_mode="truncate", **extra):
    return warehouse.load(
        table=f"p.raw.{table}",
        source_uris=[uri],
        write_mode=write_mode,
        **{"source_format": "PARQUET", "hive_partitioning_prefix": "gs://b", **extra},
    )


def test_load_replaces_a_partition(lake):
    warehouse.create_table("p.raw.t", COLUMNS, DAILY)
    write_parquet(lake, "b/t/ts=2006-02-15 00:00:00/part.parquet", {"id": [1, 2]})
    write_parquet(lake, "b/t/ts=2006-02-16 00:00:00/part.parquet", {"id": [3]})

    assert load("t", "gs://b/t/ts=2006-02-15*/*", partition="20060215") == "2"
    assert load("t", "gs://b/t/ts=2006-02-16*/*", partition="20060216") == "1"
    # Loading a partition again replaces it, and leaves the others.
    assert load("t", "gs://b/t/ts=2006-02-15*/*", partition="20060215") == "2"

    rows = query("SELECT id, strftime(ts, '%Y-%m-%d') FROM raw.t ORDER BY id")
    assert rows == [(1, "2006-02-15"), (2, "2006-02-15"), (3, "2006-02-16")]

    with pytest.raises(ValueError, match="Invalid DAY partition '2006021'"):
        load("t", "gs://b/t/*/*", partition="2006021")


def test_load_write_modes(lake):
    write_parquet(lake, "b/u/part.parquet", {"id": [1], "extra": ["x"]})
    uri = "gs://b/u/*.parquet"
    no_hive = {"columns": [{"name": "id", "type": "INT64"}]}
    no_hive["hive_partitioning_prefix"] = None

    # create_mode if_needed creates the table from the load's columns; columns
    # the table does not have are left out.
    load("u", uri, "append", **no_hive)
    load("u", uri, "append", **no_hive)
    assert query("SELECT id FROM raw.u") == [(1,), (1,)]
    load("u", uri, "truncate")
    assert query("SELECT id FROM raw.u") == [(1,)]
    with pytest.raises(ValueError, match="raw.u is not empty"):
        load("u", uri, "empty")
    with pytest.raises(ValueError, match="has no time partitioning"):
        load("u", uri, partition="20060215")
    with pytest.raises(ValueError, match="raw.v does not exist"):
        load("v", uri, create_mode="never")
    with pytest.raises(ValueError, match="write_mode must be one of"):
        load("u", uri, "WRITE_TRUNCATE")
    assert load("u", "gs://b/none/*.parquet") == "0"
    with pytest.raises(NotImplementedError, match="PARQUET files only"):
        load("u", uri, source_format="CSV")


def test_query_writes_to_a_table(lake):
    warehouse.query("CREATE SCHEMA src; CREATE TABLE src.s AS SELECT 1 AS a, 'x' AS b")
    sql = "SELECT a, b, a * 10 AS c FROM src.s"
    assert warehouse.query(sql, "p.out.q", partitioning=None) == "1"
    with pytest.raises(ValueError, match="out.q is not empty"):
        warehouse.query(sql, "p.out.q")  # the default write mode is empty
    assert warehouse.query(sql + ";", "p.out.q", write_mode="append") == "1"
    assert warehouse.query(sql, "p.out.q", write_mode="truncate") == "1"
    assert query("SELECT a, b, c FROM out.q") == [(1, "x", 10)]
    with pytest.raises(ValueError, match="out.none does not exist"):
        warehouse.query(sql, "p.out.none", create_mode="never")


def test_a_schema_called_temp_is_the_warehouse_schema(lake):
    # DuckDB has a catalog called temp; the reverse ETL's temp_dataset is one.
    assert warehouse.query("SELECT 1 AS a", "p.temp.t", partitioning=None) == "1"
    assert warehouse.query("SELECT a FROM local.temp.t", "p.out.u") == "1"
    assert query("SELECT a FROM local.temp.t") == [(1,)]


def test_the_file_is_attached_under_the_environment_catalog(lake, monkeypatch):
    """A three-part name built by the pipeline (``{reverse_etl_table_uri}``)
    resolves in a query."""
    monkeypatch.setenv("DEBUSSY__CATALOG", "analytics")
    assert warehouse.query("SELECT 1 AS a", "analytics.retl.t", partitioning=None)
    assert warehouse.query("SELECT a FROM analytics.retl.t", "x.out.u") == "1"
    assert query("SELECT a FROM out.u") == [(1,)]
    monkeypatch.setenv("DEBUSSY__CATALOG", "temp")  # reserved by DuckDB
    assert query("SELECT a FROM local.out.u") == [(1,)]


def test_extract_writes_csv_parquet_and_json(lake):
    import pandas as pd

    warehouse.query("CREATE SCHEMA d; CREATE TABLE d.t AS SELECT 1 AS a, 'x' AS b")
    path = warehouse.extract("p.d.t", "gs://b/out/t-*.csv", field_delimiter=";")
    assert path == str(lake / "lake/b/out/t-000000000000.csv")
    assert Path(path).read_text().splitlines() == ["a;b", "1;x"]

    path = warehouse.extract(
        "p.d.t", ["gs://b/out/t.parquet"], format="PARQUET", compression="SNAPPY"
    )
    assert pd.read_parquet(path).to_dict("records") == [{"a": 1, "b": "x"}]
    path = warehouse.extract(
        "p.d.t", "gs://b/out/t.json", format="NEWLINE_DELIMITED_JSON"
    )
    assert json.loads(Path(path).read_text()) == {"a": 1, "b": "x"}
    with pytest.raises(NotImplementedError, match="AVRO"):
        warehouse.extract("p.d.t", "gs://b/out/t.avro", format="AVRO")


def test_gcs_uris_need_a_storage_root(lake, monkeypatch):
    monkeypatch.delenv(nocloud.STORAGE_ROOT_VARIABLE)
    with pytest.raises(ValueError, match="set DEBUSSY__NOCLOUD__STORAGE_ROOT"):
        load("t", "gs://b/t/*")


def test_warehouse_duckdb_in_the_environment_uses_the_default_file(
    tmp_path, monkeypatch
):
    from debussy.core.config.environment import ConfigEnvironment

    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv(nocloud.WAREHOUSE_VARIABLE, raising=False)
    monkeypatch.setenv(core_warehouse.WAREHOUSE_TYPE_VARIABLE, "")
    ConfigEnvironment.load_from_dict(
        {
            "name": "test",
            "warehouse": "duckdb",
            "layers": {
                "raw": {"raw_vault_bucket": "lake/raw_vault", "raw_dataset": "raw"},
                "clean": {"trusted_dataset": "trusted"},
                "reverse_etl": {
                    "reverse_etl_dataset": "reverse_etl",
                    "temp_dataset": "temp",
                    "reverse_etl_bucket": "lake/reverse_etl",
                },
            },
        }
    )
    assert warehouses.configured_warehouse() == "duckdb"
    actions.resolve("warehouse.query")(sql="SELECT 1")
    assert (tmp_path / ".debussy/local/data/warehouse.duckdb").exists()


def test_run_the_sqlite_example_with_no_cloud(tmp_path, monkeypatch, capsys):
    """The no-cloud slice: SQLite -> Parquet files -> DuckDB, with the CLI."""
    database = tmp_path / "sakila.db"
    with sqlite3.connect(database) as connection:
        connection.executescript((EXAMPLE / "sakila.sql").read_text())
    monkeypatch.setenv("SQLITE_SAKILA_CONNECTION", json.dumps({"path": str(database)}))
    for variable in (nocloud.STORAGE_ROOT_VARIABLE, nocloud.WAREHOUSE_VARIABLE):
        # Recorded so the values the CLI sets are removed after the test.
        monkeypatch.setenv(variable, "")
        monkeypatch.delenv(variable)
    monkeypatch.chdir(tmp_path)
    pipeline = copytree(EXAMPLE, tmp_path / "ingestion")
    schema = pipeline / "table_schemas/sqlite_sakila_film_actor.yaml"
    original = schema.read_text()
    args = [
        "run",
        str(pipeline / "composition.yaml"),
        "--env",
        str(REPO_ROOT / "examples/environment.yaml"),
        "--root",
        str(REPO_ROOT),
        "--logical-date",
        "2006-02-15",
        "--data-interval-end",
        "2006-02-16",
        "--storage-root",
        "lake",
        "--warehouse",
        "dw.duckdb",
        "-q",
    ]

    for description in ("Credits", "Film credits"):  # a rerun replaces the partition
        schema.write_text(f"description: {description}\n" + original)
        assert main(args) == 0, capsys.readouterr()
        assert query(
            "SELECT comment FROM duckdb_tables() WHERE table_name='sqlite_sakila_film_actor'"
        ) == [(description,)]
        assert query(
            "SELECT comment FROM duckdb_columns() "
            "WHERE table_name='sqlite_sakila_film_actor' AND column_name='actor_id'"
        ) == [("A foreign key identifying the actor",)]

    files = sorted((tmp_path / "lake").rglob("*.parquet"))
    assert files
    assert system_path("_ts_window_start=2006-02-15 00:00:00") in str(files[0])
    connection = duckdb.connect(str(tmp_path / "dw.duckdb"))
    connection.execute("SET TimeZone = 'UTC'")
    rows = connection.execute(
        "SELECT actor_id, film_id, strftime(_ts_window_start, '%Y-%m-%d'), "
        "_load_flag, length(_hash_key) FROM debussy_raw.sqlite_sakila_film_actor "
        "ORDER BY actor_id, film_id"
    ).fetchall()
    assert rows == [
        (1, 1, "2006-02-15", "incr", 32),
        (1, 23, "2006-02-15", "incr", 32),
        (2, 3, "2006-02-15", "incr", 32),
        (2, 31, "2006-02-15", "incr", 32),
        (3, 17, "2006-02-15", "incr", 32),
    ]


def test_query_truncates_only_its_partition(lake):
    """A reverse ETL rerun replaces its day instead of adding the rows again."""
    day = {"type": "DAY", "field": "d"}
    for date in ("2022-01-01", "2022-01-02", "2022-01-01"):
        sql = f"SELECT 1 AS a, TIMESTAMP '{date} 00:00:00' AS d"
        partition = date.replace("-", "")
        assert (
            warehouse.query(
                sql,
                "p.out.days",
                write_mode="truncate",
                partitioning=day,
                partition=partition,
            )
            == "1"
        )
    assert query("SELECT strftime(d, '%Y%m%d') FROM out.days ORDER BY d") == [
        ("20220101",),
        ("20220102",),
    ]


def test_query_truncate_replaces_the_columns_of_the_table(lake):
    def replace(sql):
        return warehouse.query(sql, "p.out.t", write_mode="truncate")

    replace("SELECT 1 AS a, 'x' AS b")
    replace("SELECT 'y' AS b, 1.5 AS a, 2 AS c -- a comment on the last line")
    assert query("SELECT * FROM out.t") == [("y", Decimal("1.5"), 2)]


@pytest.mark.parametrize("partition", [None, "20220101"])
def test_a_query_that_fails_leaves_the_table_as_it_was(lake, partition):
    write = {
        "destination_table": "p.out.t",
        "write_mode": "truncate",
        "partitioning": {"type": "DAY", "field": "d"},
        "partition": partition,
    }
    warehouse.query("SELECT '1' AS a, DATE '2022-01-01' AS d", **write)
    with pytest.raises(duckdb.ConversionException):
        warehouse.query("SELECT CAST('x' AS INT) AS a, DATE '2022-01-01' AS d", **write)
    assert query("SELECT a FROM out.t") == [("1",)]


def test_the_logical_date_partition_of_each_partition_type():
    assert core_warehouse.logical_date_partition("DAY") == (
        "{{ logical_date.strftime('%Y%m%d') }}"
    )
    assert core_warehouse.logical_date_partition("hour") == (
        "{{ logical_date.strftime('%Y%m%d%H') }}"
    )
    with pytest.raises(ValueError, match="WEEK"):
        core_warehouse.logical_date_partition("WEEK")


def test_truncate_without_a_partition_warns(lake, caplog):
    caplog.set_level("WARNING")
    sql = "SELECT 1 AS a"
    warehouse.query(sql, "p.out.all", write_mode="truncate")
    assert "truncate without a partition deletes every row" in caplog.text
    caplog.clear()
    day = {"type": "DAY", "field": "d"}
    warehouse.query(
        "SELECT 1 AS a, TIMESTAMP '2022-01-01 00:00:00' AS d",
        "p.out.days",
        write_mode="truncate",
        partitioning=day,
        partition="20220101",
    )
    assert caplog.text == ""
