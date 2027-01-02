"""The Actian warehouse (``warehouse: {type: actian}``): the SQL each action
runs, on a fake DB-API connection that answers the catalog lookups. No
Actian server runs in the tests."""

import json
import re
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from debussy.core.config.environment import ConfigEnvironment
from debussy.core.contracts.rows import Rows
from debussy.core.contracts.types import NativeColumn
from debussy.provider.platform.actian.data_platform import comments, warehouse
from debussy.provider.platform.actian.data_platform import sql as db

TABLE = "my-db.debussy_raw.film_actor"
COLUMNS = [
    {"name": "actor_id", "type": "BIGINT"},
    {"name": "last_update", "type": "TIMESTAMP WITH TIME ZONE"},
    {"name": "_hash_key", "type": "VARCHAR"},
]


class FakeCursor:
    def __init__(self, database):
        self.database = database
        self.rowcount = -1
        self._rows = []
        self.description = None

    def execute(self, statement, parameters=()):
        statement = " ".join(statement.split())
        self.database.statements.append(statement)
        self._rows, self.rowcount = self.database.answer(statement, parameters)
        if statement.startswith("SELECT * FROM"):
            self.description = [(name,) for name in self.database.extract_columns]

    def fetchall(self):
        rows, self._rows = self._rows, []
        return rows

    def fetchmany(self, size):
        rows, self._rows = self._rows[:size], self._rows[size:]
        return rows

    def close(self):
        pass


class FakeDatabase:
    """Answers the catalog lookups from ``tables`` (schema.table -> columns),
    ``schemas`` and ``partitioning``, and records every statement."""

    def __init__(self, tables=None, schemas=(), partitioning=None):
        self.tables = dict(tables or {})
        self.schemas = set(schemas)
        self.partitioning = partitioning
        self.statements = []
        self.committed = False
        self.extract_rows = []
        self.extract_columns = []
        #: Column (``None`` for the table), short remark and long remark.
        self.comments = []
        #: The columns of the query, and of each table (``sql.table_layout``).
        self.query_layout = []
        self.layouts = {}

    def answer(self, statement, parameters):
        if "column_length" in statement:
            schema, table = parameters
            name = f"{schema}.{table}".lower()
            if "debussy_query_" in name:
                return list(self.query_layout), -1
            return list(self.layouts.get(name, [])), -1
        if "FROM iicolumns" in statement:
            schema, table = parameters
            return list(self.tables.get(f"{schema}.{table}".lower(), [])), -1
        if "FROM iischema" in statement:
            return ([(1,)] if parameters[0] in self.schemas else []), -1
        if "partition_type, partition_field" in statement:
            return ([self.partitioning] if self.partitioning else []), -1
        if "FROM iidb_comments" in statement:
            return [row[1:] for row in self.comments if row[0] is None], -1
        if "FROM iidb_subcomments" in statement:
            return [row for row in self.comments if row[0] is not None], -1
        if statement.startswith("SELECT count(*)"):
            return [(0,)], -1
        if statement.startswith("SELECT * FROM"):
            return list(self.extract_rows), -1
        if statement.startswith("INSERT INTO"):
            return [], 5
        return [], -1

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.committed = True

    def rollback(self):
        pass

    def close(self):
        pass


@pytest.fixture
def database(monkeypatch):
    database = FakeDatabase()
    monkeypatch.setattr(db, "open_connection", lambda connection_id: database)
    return database


def test_column_types():
    for iso, native in {
        "VARCHAR": "VARCHAR(4000)",
        "CHAR(3)": "VARCHAR(3)",
        "VARBINARY(16)": "VARBYTE(16)",
        "SMALLINT": "SMALLINT",
        "DECIMAL(10, 2)": "DECIMAL(10, 2)",
        "REAL": "FLOAT8",
        "DATE": "ANSIDATE",
        "TIME": "TIME(6)",
        "TIME(3)": "TIME(3)",
        "TIMESTAMP": "TIMESTAMP",
        "TIMESTAMP(9)": "TIMESTAMP(9)",
        "TIMESTAMP(3) WITH TIME ZONE": "TIMESTAMP(3) WITH TIME ZONE",
        "INTERVAL YEAR": "INTERVAL YEAR TO MONTH",
        "INTERVAL HOUR TO SECOND": "INTERVAL DAY TO SECOND",
        "JSON": "VARCHAR(4000)",
        "GEOGRAPHY": "VARCHAR(4000)",
    }.items():
        assert db.column_type({"type": iso}) == native
    for column, message in (
        ({"type": "ROW"}, "no nested or repeated"),
        ({"type": "DATE", "mode": "REPEATED"}, "no nested or repeated"),
        ({"type": "INTERVAL"}, "no type for INTERVAL"),
        ({"type": "VARCHAR(32001)"}, "the longest is 32000"),
        ({"type": "DECIMAL(76, 38)"}, r"Declare the precision.*DECIMAL\(38, 20\)"),
    ):
        with pytest.raises(ValueError, match=f"Column c: .*{message}"):
            db.column_type({"name": "c", **column})


def test_partition_ranges():
    assert [str(t) for t in db.partition_range("20060215", "DAY")] == [
        "2006-02-15 00:00:00",
        "2006-02-16 00:00:00",
    ]
    assert str(db.partition_range("200612", "MONTH")[1]) == "2007-01-01 00:00:00"
    with pytest.raises(ValueError, match="Invalid DAY partition"):
        db.partition_range("2006", "DAY")


def test_hive_values():
    uri = (
        "gs://vault/sqlite/sakila/film_actor/_load_flag=incr/"
        "_ts_window_start=2006-02-15 00:00:00/_ts_logical=2006-02-15 00:00:00+0000"
        "/*.parquet"
    )
    assert warehouse.hive_values(uri, "gs://vault/sqlite/sakila/film_actor/") == {
        "_load_flag": "incr",
        "_ts_window_start": "2006-02-15 00:00:00",
        "_ts_logical": "2006-02-15 00:00:00+0000",
    }
    assert warehouse._constant(
        "2006-02-15 00:00:00+0000", "TIMESTAMP WITH TIME ZONE"
    ) == ("CAST('2006-02-15 00:00:00+00:00' AS TIMESTAMP WITH TIME ZONE)")


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2006-02-15T00-00-00", "2006-02-15 00:00:00"),
        ("2006-02-15T13-05-09+0000", "2006-02-15 13:05:09+00:00"),
        ("2006-02-15_13-05-09-0300", "2006-02-15 13:05:09-03:00"),
        ("incr", "incr"),
    ],
)
def test_a_timestamp_written_for_a_path_is_read_back(value, expected):
    assert warehouse._constant(value, "T") == f"CAST('{expected}' AS T)"


@pytest.mark.parametrize(
    "uri",
    [
        "gs://v/a/_ts_window_start=2006-02-15 00:00:00/*.parquet",
        "gs://v/a/_ts_window_start=2006-02-15T00:00:00/*.parquet",
        "gs://v/a b/*.parquet",
    ],
)
def test_load_refuses_a_path_hadoop_cannot_open(database, uri):
    with pytest.raises(ValueError, match="takes no ':' or space"):
        warehouse.load(TABLE, uri, columns=COLUMNS, type_system="iso")
    assert database.statements == []


def test_create_table_creates_its_schema_and_keeps_the_partitioning(database):
    result = warehouse.create_table(
        TABLE,
        columns=COLUMNS,
        type_system="iso",
        partitioning={"type": "DAY", "field": "last_update"},
    )
    assert result == "debussy_raw.film_actor"
    assert not any(s.startswith("CREATE SCHEMA") for s in database.statements)
    assert (
        'CREATE TABLE "debussy_raw"."film_actor" ("actor_id" BIGINT, '
        '"last_update" TIMESTAMP WITH TIME ZONE, "_hash_key" VARCHAR(4000))'
    ) in database.statements
    assert any(
        "debussy_partitioning" in s and "CREATE TABLE" in s for s in database.statements
    )
    assert database.committed


def test_an_existing_table_is_kept(database):
    database.tables["debussy_raw.film_actor"] = [("actor_id", "BIGINT")]
    assert (
        warehouse.create_table(TABLE, columns=COLUMNS, type_system="iso")
        == "debussy_raw.film_actor"
    )
    assert not any(s.startswith("CREATE") for s in database.statements)
    with pytest.raises(ValueError, match="already exists"):
        warehouse.create_table(
            TABLE, columns=COLUMNS, type_system="iso", if_exists="fail"
        )


def test_comments_follow_the_physical_table_and_escape_the_text(user_database, caplog):
    column = {"name": 'actor"id', "type": "BIGINT", "description": "Actor's id"}
    warehouse.create_table(
        TABLE, [column], type_system="iso", description="Films and actors"
    )
    assert user_database.statements[-2:] == [
        """COMMENT ON TABLE "debussy"."raw__film_actor" IS 'Films and actors'""",
        """COMMENT ON COLUMN "debussy"."raw__film_actor"."actor""id" IS 'Actor''s id'""",
    ]
    user_database.tables["debussy.raw__film_actor"] = [(column["name"], "BIGINT")]
    user_database.statements.clear()
    warehouse.update_table(
        TABLE,
        [{**column, "description": "aé" + "é" * 799 + "private"}],
        type_system="iso",
        description="",
    )
    assert [s for s in user_database.statements if s.startswith("COMMENT")] == [
        """COMMENT ON COLUMN "debussy"."raw__film_actor"."actor""id" IS '"""
        + "a"
        + "é" * 799
        + "'"
    ]
    assert "1600" in caplog.text
    assert "private" not in caplog.text


def test_comment_failure_keeps_the_schema_change(database, monkeypatch, caplog):
    commits_before_comment = []

    def answer(statement, parameters):
        if statement.startswith("COMMENT ON"):
            commits_before_comment.append(database.committed)
            raise PermissionError("private note")
        return [], -1

    monkeypatch.setattr(database, "answer", answer)
    result = warehouse.create_table(
        TABLE, COLUMNS, type_system="iso", description="private note"
    )
    assert result == "debussy_raw.film_actor"
    assert commits_before_comment == [True]
    assert "comment" in caplog.text
    assert "private note" not in caplog.text


def test_a_failed_comment_does_not_lose_the_others(database, monkeypatch, caplog):
    kept, pending = [], []

    def answer(statement, parameters):
        if statement.startswith("COMMENT ON"):
            if '"last_update"' in statement:
                raise PermissionError("private note")
            pending.append(statement)
        return [], -1

    def commit():
        kept.extend(pending)
        pending.clear()

    monkeypatch.setattr(database, "answer", answer)
    monkeypatch.setattr(database, "commit", commit)
    monkeypatch.setattr(database, "rollback", pending.clear)
    columns = [{**column, "description": "private note"} for column in COLUMNS]
    warehouse.create_table(TABLE, columns, type_system="iso", description="Films")
    table = '"debussy_raw"."film_actor"'
    assert kept == [
        f"COMMENT ON TABLE {table} IS 'Films'",
        f"COMMENT ON COLUMN {table}.\"actor_id\" IS 'private note'",
        f"COMMENT ON COLUMN {table}.\"_hash_key\" IS 'private note'",
    ]
    assert "of column last_update" in caplog.text
    assert "actor_id" not in caplog.text
    assert "private note" not in caplog.text


def test_only_the_comments_that_changed_are_set(database):
    database.tables["debussy_raw.film_actor"] = [(c["name"], "BIGINT") for c in COLUMNS]
    database.comments = [
        (None, "", "Films  "),
        ("actor_id  ", None, "A key"),
        ("last_update", "Before", None),
    ]
    columns = [
        {**column, "description": text}
        for column, text in zip(COLUMNS, ("A key", "After", "A hash"), strict=True)
    ]
    warehouse.update_table(TABLE, columns, type_system="iso", description="Films")
    assert [s for s in database.statements if s.startswith("COMMENT")] == [
        """COMMENT ON COLUMN "debussy_raw"."film_actor"."last_update" IS 'After'""",
        """COMMENT ON COLUMN "debussy_raw"."film_actor"."_hash_key" IS 'A hash'""",
    ]


def test_every_comment_is_set_when_the_catalog_cannot_be_read(database, monkeypatch):
    def denied(*args):
        raise PermissionError

    monkeypatch.setattr(comments, "read", denied)
    warehouse.create_table(TABLE, COLUMNS, type_system="iso", description="Films")
    assert database.statements[-1].startswith("COMMENT ON TABLE")


def test_a_lost_connection_for_the_comments_keeps_the_table(
    database, monkeypatch, caplog
):
    connections = iter([database])
    monkeypatch.setattr(db, "open_connection", lambda connection_id: next(connections))
    assert (
        warehouse.create_table(TABLE, COLUMNS, type_system="iso", description="Films")
        == "debussy_raw.film_actor"
    )
    assert "Could not set the table and column comments" in caplog.text


def test_external_tables_read_their_prefix_with_spark(database):
    database.schemas.add("debussy_raw")
    warehouse.create_table(
        TABLE,
        columns=COLUMNS,
        type_system="iso",
        external={"source_uri_prefix": "gs://vault/film_actor", "format": "PARQUET"},
    )
    assert database.statements[-1].endswith(
        "USING SPARK WITH REFERENCE='gs://vault/film_actor/', FORMAT='parquet'"
    )


def test_update_table_adds_new_columns(database):
    database.tables["debussy_raw.film_actor"] = [("actor_id", "BIGINT")]
    warehouse.update_table(TABLE, columns=COLUMNS, type_system="iso")
    added = [s for s in database.statements if "ADD COLUMN" in s]
    assert added == [
        'ALTER TABLE "debussy_raw"."film_actor" ADD COLUMN "last_update" '
        "TIMESTAMP WITH TIME ZONE",
        'ALTER TABLE "debussy_raw"."film_actor" ADD COLUMN "_hash_key" VARCHAR(4000)',
    ]


def test_a_load_that_creates_the_table_keeps_column_descriptions(database, monkeypatch):
    reads = iter([[], [("amount", "BIGINT")]])
    monkeypatch.setattr(db, "table_columns", lambda *args: next(reads))
    database.schemas.add("debussy_raw")
    rows = warehouse.load(
        "p.debussy_raw.orders",
        "gs://vault/orders/*.parquet",
        columns=[{"name": "amount", "type": "BIGINT", "description": "US cents"}],
        type_system="iso",
    )
    assert rows == "5"
    assert database.statements[-1] == (
        """COMMENT ON COLUMN "debussy_raw"."orders"."amount" IS 'US cents'"""
    )


def test_load_reads_a_time_as_a_timestamp(database):
    # Actian's external tables read a TIME column of a Parquet file as a timestamp.
    database.tables["debussy_raw.t"] = [("opens_at", "TIME"), ("n", "BIGINT")]
    warehouse.load(
        "db.debussy_raw.t",
        ["gs://vault/t/*.parquet"],
        columns=[{"name": "opens_at", "type": "TIME"}, {"name": "n", "type": "BIGINT"}],
        type_system="iso",
    )
    external, insert = (
        next(s for s in database.statements if s.startswith(start))
        for start in ("CREATE EXTERNAL TABLE", "INSERT INTO")
    )
    assert '("opens_at" TIMESTAMP, "n" BIGINT) USING SPARK' in external
    assert '("opens_at", "n") SELECT CAST("opens_at" AS TIME(6)), "n" FROM' in insert


def test_load_reads_a_time_finer_than_microseconds_from_text(database):
    kind = "TIMESTAMP(7) WITH TIME ZONE"
    database.tables["debussy_raw.t"] = [("at", kind), ("opens_at", "TIME(7)")]
    warehouse.load(
        "p.debussy_raw.t",
        source_uris=["gs://b/raw/t/*.parquet"],
        columns=[{"name": "at", "type": kind}, {"name": "opens_at", "type": "TIME(7)"}],
        type_system="iso",
    )
    [external] = [s for s in database.statements if "EXTERNAL TABLE" in s]
    [insert] = [s for s in database.statements if s.startswith("INSERT INTO")]
    assert '("at" VARCHAR(40), "opens_at" VARCHAR(40)) USING SPARK' in external
    assert f'SELECT CAST("at" AS {kind}), CAST("opens_at" AS TIME(7)) FROM' in insert


def test_load_replaces_a_partition_through_an_external_table(database):
    database.tables["debussy_raw.film_actor"] = [
        ("actor_id", "BIGINT"),
        ("last_update", "TIMESTAMP WITH TIME ZONE"),
        ("_hash_key", "VARCHAR"),
        ("_load_flag", "VARCHAR"),
        ("_ts_window_start", "TIMESTAMP WITH TIME ZONE"),
    ]
    database.tables["debussy_raw.debussy_partitioning"] = [("table_name", "VARCHAR")]
    database.partitioning = ("DAY", "_ts_window_start")
    prefix = "gs://vault/sqlite/sakila/film_actor"
    uri = f"{prefix}/_load_flag=incr/_ts_window_start=2006-02-15T00-00-00/*.parquet"
    rows = warehouse.load(
        TABLE,
        [uri],
        partition="20060215",
        hive_partitioning_prefix=prefix + "/",
        columns=COLUMNS,
        type_system="iso",
        write_mode="truncate",
    )
    assert rows == "5"
    statements = [s for s in database.statements if not s.startswith("SELECT")]
    assert statements[0] == (
        'DELETE FROM "debussy_raw"."film_actor" WHERE "_ts_window_start" >= '
        "TIMESTAMP '2006-02-15 00:00:00' AND \"_ts_window_start\" < "
        "TIMESTAMP '2006-02-16 00:00:00'"
    )
    staging = re.search(r'"(debussy_load_\w+)"', statements[1]).group(1)
    assert statements[1].startswith(f'CREATE EXTERNAL TABLE "debussy_raw"."{staging}"')
    assert statements[1].endswith(
        f"USING SPARK WITH REFERENCE='{uri}', FORMAT='parquet'"
    )
    assert statements[2] == (
        'INSERT INTO "debussy_raw"."film_actor" ("actor_id", "last_update", '
        '"_hash_key", "_load_flag", "_ts_window_start") SELECT "actor_id", '
        '"last_update", "_hash_key", CAST(\'incr\' AS VARCHAR), '
        "CAST('2006-02-15 00:00:00' AS TIMESTAMP WITH TIME ZONE) "
        f'FROM "debussy_raw"."{staging}"'
    )
    assert statements[3] == f'DROP TABLE "debussy_raw"."{staging}"'


def test_a_partition_needs_a_partitioned_table(database):
    database.tables["debussy_raw.film_actor"] = [("actor_id", "BIGINT")]
    with pytest.raises(ValueError, match="no time partitioning"):
        warehouse.load(
            TABLE,
            "gs://v/*.parquet",
            partition="20060215",
            columns=COLUMNS,
            type_system="iso",
        )


def test_query_into_a_new_table(database):
    rows = warehouse.query(
        sql="SELECT actor_id, count(*) AS films FROM debussy_raw.film_actor GROUP BY 1;",
        destination_table="my-db.reverse_etl.films",
        write_mode="truncate",
    )
    assert rows == "5"
    assert (
        'CREATE TABLE "reverse_etl"."films" AS SELECT * FROM (SELECT actor_id, '
        "count(*) AS films FROM debussy_raw.film_actor GROUP BY 1 ) debussy_query "
        "WHERE 1 = 0"
    ) in database.statements
    assert database.statements[-1].startswith(
        'INSERT INTO "reverse_etl"."films" SELECT'
    )


def test_extract_writes_sharded_files(database, tmp_path, monkeypatch):
    monkeypatch.setattr(warehouse, "EXTRACT_BATCH_ROWS", 2)
    database.extract_columns = ["actor_id", "films"]
    database.extract_rows = [(1, 10), (2, 20), (3, 30)]
    files = json.loads(
        warehouse.extract(
            "my-db.reverse_etl.films",
            [str(tmp_path / "films-*.parquet")],
            format="PARQUET",
        )
    )
    assert files == [
        str(tmp_path / "films-000000000000.parquet"),
        str(tmp_path / "films-000000000001.parquet"),
    ]
    assert pq.read_table(files[1]).to_pydict() == {"actor_id": [3], "films": [30]}


def test_extract_one_csv_file(database, tmp_path):
    database.extract_columns = ["actor_id", "films"]
    database.extract_rows = [(1, 10)]
    (path,) = json.loads(
        warehouse.extract("my-db.reverse_etl.films", str(tmp_path / "films.csv"))
    )
    assert Path(path).read_text() == "actor_id,films\n1,10\n"


def test_the_environment_names_the_warehouse_and_storage_connections(tmp_path):
    path = tmp_path / "environment.yaml"
    path.write_text(
        """
name: test
platform: {type: gcp, connection_id: google_cloud_debussy, project: my-project}
warehouse: {type: actian, connection_id: actian_warehouse, catalog: sakila}
layers:
  raw: {raw_vault_bucket: my-bucket/raw_vault, raw_dataset: debussy_raw}
  clean: {trusted_dataset: debussy_trusted}
  reverse_etl: {reverse_etl_dataset: debussy_reverse_etl, temp_dataset: debussy_temp,
                reverse_etl_bucket: my-bucket/reverse_etl}
"""
    )
    variables = ConfigEnvironment.load_from_file(str(path)).variables()
    assert variables["warehouse"] == "actian"
    assert variables["warehouse_connection_id"] == "actian_warehouse"
    assert variables["storage_connection_id"] == "google_cloud_debussy"
    assert variables["project"] == "my-project"
    assert variables["catalog"] == "sakila"
    assert variables["raw_vault_bucket"] == "gs://my-bucket/raw_vault"
    environment = ConfigEnvironment.load_from_file(str(path))
    # The warehouse has its own connection; storage keeps the platform's.
    assert environment.warehouse_provider is None
    assert environment.storage_connection_id(environment.reverse_etl_bucket) == (
        "google_cloud_debussy"
    )


def test_query_truncates_only_its_partition(database, monkeypatch):
    calls = []
    monkeypatch.setattr(db, "prepare_write", lambda *args: calls.append(args[1:]))
    warehouse.query(
        sql="SELECT 1 AS a",
        destination_table="my-db.reverse_etl.films",
        write_mode="truncate",
        partition="20060215",
    )
    assert calls == [("reverse_etl", "films", "20060215", "truncate")]


LAYOUT = [("a", "INTEGER ", 4, 0, "N"), ("b", "VARCHAR", 5, 0, "Y")]


def _query_again(database, **more):
    """The statements of a query into a table that exists, with LAYOUT's columns."""
    database.tables["trusted.t"] = [("a", "INTEGER"), ("b", "VARCHAR")]
    database.layouts["trusted.t"] = LAYOUT
    warehouse.query(
        sql="SELECT a, b FROM x -- all",
        destination_table="db.trusted.t",
        write_mode="truncate",
        **more,
    )
    return [s for s in database.statements if not s.startswith("SELECT")]


def test_a_query_with_the_same_columns_keeps_the_table(database):
    database.query_layout = LAYOUT
    created, dropped, *writes = _query_again(database)
    probe = created.split()[2]
    assert probe.startswith('"trusted"."debussy_query_')
    assert dropped == f"DROP TABLE {probe}"
    assert writes == [
        'DELETE FROM "trusted"."t"',
        'INSERT INTO "trusted"."t" ("a", "b") SELECT * FROM '
        "(SELECT a, b FROM x -- all ) debussy_query",
    ]


def test_a_query_with_other_columns_replaces_the_table(database):
    """As on BigQuery: a column in another order or of another type is not mixed up."""
    database.query_layout = LAYOUT[::-1]
    statements = _query_again(database)
    assert statements[2] == 'DROP TABLE "trusted"."t"'
    assert statements[-3].startswith('CREATE TABLE "trusted"."t" AS SELECT * FROM')
    assert statements[-1].startswith('INSERT INTO "trusted"."t" SELECT * FROM')


def test_a_query_into_a_partition_writes_its_columns_by_name(database, monkeypatch):
    monkeypatch.setattr(db, "prepare_write", lambda *args: None)
    database.query_layout = LAYOUT[::-1]
    statements = _query_again(database, partition="20060215")
    assert 'DROP TABLE "trusted"."t"' not in statements
    assert statements[-1].startswith('INSERT INTO "trusted"."t" ("b", "a") SELECT')


def test_external_tables_read_s3_through_s3a():
    assert warehouse.reference("s3://lake/raw/*.parquet") == "s3a://lake/raw/*.parquet"
    assert warehouse.reference("gs://lake/raw/") == "gs://lake/raw/"
    uri = "abfss://lake@acct.dfs.core.windows.net/raw/"
    assert warehouse.reference(uri) == uri


def test_truncate_without_a_partition_says_it_replaces_every_row(database, caplog):
    caplog.set_level("INFO")
    database.tables["debussy_raw.film_actor"] = [("actor_id", "BIGINT")]
    warehouse.load(
        TABLE,
        "gs://v/*.parquet",
        columns=COLUMNS,
        type_system="iso",
        write_mode="truncate",
    )
    assert "replacing every row of" in caplog.text


@pytest.fixture
def user_database(database, monkeypatch):
    """The connection names a user: every dataset's tables go in its schema."""
    monkeypatch.setattr(db, "settings", lambda connection_id: {"user": "Debussy"})
    return database


def test_a_dataset_prefixes_the_table_in_the_users_schema():
    assert db.locate("debussy_raw", "film_actor", "debussy") == (
        "debussy",
        "raw__film_actor",
    )
    # The examples' ``debussy_`` is dropped: the schema already says it. A bare
    # ``debussy_`` is kept, and a name without it has nothing to drop.
    assert db.locate("raw", "film_actor", "debussy") == db.locate(
        "debussy_raw", "film_actor", "debussy"
    )
    assert db.locate("debussy_", "t", "debussy") == ("debussy", "debussy___t")
    assert db.locate("debussy_raw", "t", "other_user") == ("other_user", "raw__t")
    # A dataset named as the user needs no prefix; without a user, nothing changes.
    assert db.locate("Debussy", "film_actor", "debussy") == ("Debussy", "film_actor")
    assert db.locate("debussy_raw", "film_actor", None) == ("debussy_raw", "film_actor")


def test_the_owner_is_the_connections_user_in_lower_case(user_database, monkeypatch):
    assert db.owner("actian_warehouse") == "debussy"
    monkeypatch.setattr(db, "settings", lambda connection_id: {})
    assert db.owner("actian_warehouse") is None


def test_the_owner_is_unknown_without_a_connection(monkeypatch):
    monkeypatch.delenv(db.CONNECTION_VARIABLE, raising=False)
    assert db.owner(None) is None


def test_create_table_uses_the_users_schema(user_database):
    result = warehouse.create_table(TABLE, columns=COLUMNS, type_system="iso")
    assert result == "debussy.raw__film_actor"
    # No CREATE SCHEMA (a syntax error over JDBC): the first table makes the schema.
    assert not any(s.startswith("CREATE SCHEMA") for s in user_database.statements)
    assert any(
        s.startswith('CREATE TABLE "debussy"."debussy_partitioning"')
        for s in user_database.statements
    )
    assert (
        'CREATE TABLE "debussy"."raw__film_actor" ("actor_id" BIGINT, '
        '"last_update" TIMESTAMP WITH TIME ZONE, "_hash_key" VARCHAR(4000))'
    ) in user_database.statements


def test_the_users_schema_is_created_once(user_database):
    user_database.schemas.add("debussy")
    warehouse.create_table(TABLE, columns=COLUMNS, type_system="iso")
    assert not any("debussy_partitioning" in s for s in user_database.statements)


def test_the_schema_functions_work_on_the_users_schema(user_database):
    assert warehouse.schema_exists("my-db", "debussy_raw") is False
    user_database.schemas.add("debussy")
    assert warehouse.schema_exists("my-db", "debussy_raw") is True
    assert warehouse.create_schema("my-db", "debussy_trusted") == "debussy"
    assert not any(s.startswith("CREATE") for s in user_database.statements)


def test_create_schema_creates_the_first_table(user_database):
    assert warehouse.create_schema("my-db", "debussy_raw") == "debussy"
    created = [s for s in user_database.statements if s.startswith("CREATE")]
    assert len(created) == 1
    assert created[0].startswith('CREATE TABLE "debussy"."debussy_partitioning"')


def test_load_stages_and_inserts_in_the_users_schema(user_database):
    user_database.tables["debussy.raw__film_actor"] = [
        ("actor_id", "BIGINT"),
        ("last_update", "TIMESTAMP WITH TIME ZONE"),
        ("_hash_key", "VARCHAR"),
    ]
    warehouse.load(
        TABLE, "gs://v/film_actor/*.parquet", columns=COLUMNS, type_system="iso"
    )
    statements = [s for s in user_database.statements if not s.startswith("SELECT")]
    assert statements[0].startswith('CREATE EXTERNAL TABLE "debussy"."debussy_load_')
    assert statements[1].startswith('INSERT INTO "debussy"."raw__film_actor"')
    assert statements[2].startswith('DROP TABLE "debussy"."debussy_load_')


def test_query_and_extract_use_the_users_schema(user_database, tmp_path):
    warehouse.query(
        sql="SELECT 1 AS a",
        destination_table="my-db.reverse_etl.films",
        write_mode="empty",
    )
    assert (
        'CREATE TABLE "debussy"."reverse_etl__films" AS SELECT * FROM (SELECT 1 AS a )'
        " debussy_query WHERE 1 = 0"
    ) in user_database.statements
    user_database.extract_columns = ["a"]
    user_database.extract_rows = [(1,)]
    warehouse.extract("my-db.reverse_etl.films", str(tmp_path / "films.csv"))
    assert 'SELECT * FROM "debussy"."reverse_etl__films"' in user_database.statements


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        (
            "SELECT actor_id FROM debussy_raw.film_actor GROUP BY actor_id",
            'SELECT actor_id FROM "debussy"."raw__film_actor" GROUP BY actor_id',
        ),
        (
            "select * from my-db.debussy_reverse_etl.films where x = 1",
            'select * from "debussy"."reverse_etl__films" where x = 1',
        ),
        (
            "SELECT a.x FROM debussy_raw.a a\n  JOIN debussy_trusted.b b ON a.id = b.id",
            'SELECT a.x FROM "debussy"."raw__a" a\n  JOIN "debussy"."trusted__b" b '
            "ON a.id = b.id",
        ),
        (
            "DELETE FROM debussy_temp.t; INSERT INTO debussy_temp.t SELECT 1",
            'DELETE FROM "debussy"."temp__t"; INSERT INTO "debussy"."temp__t" SELECT 1',
        ),
        (
            "SELECT EXTRACT(YEAR FROM fa.last_update), COUNT(*) "
            "FROM debussy_raw.film_actor fa",
            "SELECT EXTRACT(YEAR FROM fa.last_update), COUNT(*) "
            'FROM "debussy"."raw__film_actor" fa',
        ),
    ],
)
def test_a_query_names_the_datasets_tables_as_actian_has_them(sql, expected):
    assert db.rewrite(sql, "debussy") == expected


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT a.actor_id, b.films FROM a JOIN b ON a.id = b.id",
        'SELECT * FROM "other"."table"',
        "SELECT * FROM debussy.raw__film_actor",
        "SELECT * FROM Debussy.raw__film_actor",
        "SELECT * FROM (SELECT 1 AS a) debussy_query",
        "SELECT * FROM s.f(1)",
        "SELECT * FROM a.b.c.d",
        "SELECT EXTRACT(YEAR FROM fa.last_update) FROM film_actor fa",
        "SELECT extract(year from fa.last_update) FROM film_actor fa",
        "SELECT TRIM(BOTH ' ' FROM t.name) FROM t",
        "SELECT SUBSTRING(t.name FROM t.start) FROM t",
        "SELECT * FROM a, b WHERE a.x IS DISTINCT FROM b.y",
    ],
)
def test_a_query_keeps_columns_quoted_names_and_the_users_own_tables(sql):
    assert db.rewrite(sql, "debussy") == sql


def test_a_query_is_unchanged_without_a_user():
    sql = "SELECT * FROM debussy_raw.film_actor"
    assert db.rewrite(sql, None) == sql


def test_the_reverse_etl_query_reads_the_users_schema(user_database):
    warehouse.query(
        sql="SELECT actor_id, count(*) AS films FROM debussy_raw.film_actor "
        "GROUP BY actor_id",
        destination_table="my-db.debussy_reverse_etl.films",
        write_mode="append",
    )
    assert (
        'INSERT INTO "debussy"."reverse_etl__films" SELECT * FROM (SELECT actor_id, '
        'count(*) AS films FROM "debussy"."raw__film_actor" GROUP BY actor_id ) '
        "debussy_query"
    ) in user_database.statements


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        (
            "SELECT 'copied FROM debussy_raw.t' AS note FROM debussy_raw.t",
            'SELECT \'copied FROM debussy_raw.t\' AS note FROM "debussy"."raw__t"',
        ),
        (
            "SELECT 'it''s (' AS a FROM debussy_raw.t",
            "SELECT 'it''s (' AS a FROM \"debussy\".\"raw__t\"",
        ),
        (
            "SELECT EXTRACT(YEAR FROM ')' ) AS y FROM debussy_raw.t",
            'SELECT EXTRACT(YEAR FROM \')\' ) AS y FROM "debussy"."raw__t"',
        ),
        (
            "-- read FROM debussy_raw.old\nSELECT * FROM debussy_raw.t /* FROM x.y */",
            '-- read FROM debussy_raw.old\nSELECT * FROM "debussy"."raw__t" /* FROM x.y */',
        ),
    ],
)
def test_strings_and_comments_are_never_rewritten(sql, expected):
    assert db.rewrite(sql, "debussy") == expected


@pytest.mark.parametrize(
    ("owner", "expected"),
    [
        ("ana", ['"ana"."mine"', "debussy_raw.film", "sales.total__day"]),
        (None, ['"mine"', '"raw__film"', '"sales__total__day"']),
    ],
)
def test_the_tables_have_the_names_of_the_datasets(
    database, monkeypatch, owner, expected
):
    monkeypatch.setattr(db, "owner", lambda connection_id: owner)
    names = ["raw__film", "sales__total__day", "mine", db.PARTITIONING_TABLE]
    database.answer = lambda statement, parameters: ([(name,) for name in names], -1)
    assert warehouse.tables("my-db", ["debussy_raw", "sales"]) == expected


def test_the_columns_of_the_tables(database, monkeypatch):
    monkeypatch.setattr(db, "owner", lambda connection_id: "ana")
    asked = []

    def describe(connection, query):
        asked.append(query)
        return [NativeColumn("id", "INTEGER")]

    monkeypatch.setattr(warehouse, "describe", describe)
    found = warehouse.columns(["debussy_raw.film", '"ana"."mine"'])
    column = [("id", "integer")]
    assert found == {"debussy_raw.film": column, '"ana"."mine"': column}
    assert asked == [
        'SELECT * FROM "ana"."raw__film"',
        'SELECT * FROM "ana"."mine"',
    ]


def test_the_first_rows_of_a_query(database, monkeypatch):
    monkeypatch.setattr(db, "owner", lambda connection_id: "ana")
    database.extract_columns = ["id"]
    database.extract_rows = [(1,), (2,)]
    found = warehouse.read("SELECT * FROM debussy_raw.film", 1)
    assert found == Rows(["id"], [(1,)], True)
    assert database.statements == [
        "SET SESSION READ ONLY",
        'SELECT * FROM "ana"."raw__film"',
    ]
    assert not database.committed
