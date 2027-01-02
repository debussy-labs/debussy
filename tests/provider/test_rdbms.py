"""The database registry (``debussy.routing.rdbms``) and the entry of each database."""

from importlib import import_module

import pytest

from debussy.core.contracts import types
from debussy.core.contracts.types import NativeColumn
from debussy.engine.pandas import rdbms, reverse_etl
from debussy.engine.spark.jdbc import driver_artifacts, jdbc
from debussy.provider.database.mssql import types as mssql_types
from debussy.provider.database.mysql import types as mysql_types
from debussy.provider.database.postgresql import types as postgresql_types
from debussy.provider.database.sqlite import types as sqlite_types
from debussy.provider.platform.actian import types as actian_types
from debussy.routing import rdbms as rdbms_routing

DATABASES = ["ingres", "mssql", "mysql", "postgresql", "sqlite"]


def test_the_registered_databases_and_their_other_names():
    assert sorted(rdbms_routing.registered()) == DATABASES
    aliases = {k: v for k, v in rdbms_routing.names().items() if k != v}
    assert aliases == {
        "mariadb": "mysql",
        "postgres": "postgresql",
        "sqlserver": "mssql",
    }
    assert rdbms_routing.find("PostgreS") is rdbms_routing.find("postgresql")
    assert rdbms_routing.find("nosuchdb") is None


def test_every_database_is_a_destination_but_ingres():
    """A new database needs an ``upsert_statement`` (``CODING_STANDARDS.md``)."""
    only_sources = set(rdbms_routing.names()) - set(rdbms_routing.destinations())
    assert only_sources == {"ingres"}


def test_a_database_that_is_only_a_source_is_refused_as_a_destination():
    with pytest.raises(ValueError, match="Unsupported database type 'ingres'"):
        reverse_etl.database_type({"type": "ingres"}, "mysql")


@pytest.mark.parametrize("name", DATABASES)
def test_every_entry_has_what_the_router_documents(name):
    entry = rdbms_routing.find(name)
    assert isinstance(entry.ALIASES, tuple)
    driver_class, url = entry.JDBC
    assert "." in driver_class
    assert url.startswith("jdbc:")
    assert driver_artifacts()[name] == entry.JDBC_ARTIFACT
    assert entry.READ_ONLY_SESSION is None or entry.READ_ONLY_SESSION
    assert callable(entry.column_type)
    assert callable(entry.iso_type)
    assert hasattr(entry, "DRIVER") != hasattr(entry, "read_query")
    # A server has a port to propose, and a file has none.
    assert hasattr(entry, "PORT") != getattr(entry, "IS_FILE", False)


def test_an_alias_two_databases_have_is_an_error(monkeypatch):
    monkeypatch.setattr(rdbms_routing.find("mssql"), "ALIASES", ("postgres",))
    with pytest.raises(ValueError, match="are both named 'postgres'"):
        rdbms_routing.names()


def test_aliases_name_the_same_source():
    settings = {"host": "h", "user": "u", "password": "p"}
    url = rdbms.connection_url("mariadb", settings, "d")
    assert url.drivername == "mysql+pymysql"
    assert jdbc("sqlserver") == jdbc("mssql")


def test_a_source_without_an_entry_needs_a_driver_or_a_url():
    with pytest.raises(ValueError, match="No default driver for source_type 'oracle'"):
        rdbms.connection_url("Oracle", {"host": "h"}, "d")
    own = {"host": "h", "driver": "oracle+oracledb"}
    assert rdbms.connection_url("oracle", own, "d").drivername == "oracle+oracledb"


#: Database -> (native column, its ISO type, the native type that one becomes). The last
#: is wider than the first where there is a comment.
C = NativeColumn
ROUND_TRIPS = {
    "mysql": [
        (C("c", "tinyint", precision=3), "SMALLINT", "SMALLINT"),  # 1 byte
        (C("c", "tinyint unsigned", precision=3), "SMALLINT", "SMALLINT"),
        (C("c", "smallint", precision=5), "SMALLINT", "SMALLINT"),
        (C("c", "smallint unsigned", precision=5), "INTEGER", "INT"),  # signed
        (C("c", "mediumint", precision=7), "INTEGER", "INT"),  # 3 bytes
        (C("c", "mediumint unsigned", precision=7), "INTEGER", "INT"),
        (C("c", "int", precision=10), "INTEGER", "INT"),
        (C("c", "int unsigned zerofill", precision=10), "BIGINT", "BIGINT"),
        (C("c", "bigint", precision=19), "BIGINT", "BIGINT"),
        (C("c", "bigint unsigned", precision=20), "DECIMAL(20, 0)", "DECIMAL(20, 0)"),
        (C("c", "decimal", None, 10, 2), "DECIMAL(10, 2)", "DECIMAL(10, 2)"),
        (C("c", "decimal unsigned", None, 10, 2), "DECIMAL(10, 2)", "DECIMAL(10, 2)"),
        (C("c", "float", precision=12), "REAL", "FLOAT"),
        (C("c", "double", precision=22), "DOUBLE PRECISION", "DOUBLE"),
        (C("c", "bit", precision=9), "BINARY(2)", "BINARY(2)"),  # whole bytes
        (C("c", "year"), "SMALLINT", "SMALLINT"),
        (C("c", "char", 3), "CHAR(3)", "CHAR(3)"),
        (C("c", "varchar", 20), "VARCHAR(20)", "VARCHAR(20)"),
        (C("c", "tinytext", 255), "VARCHAR(255)", "VARCHAR(255)"),
        (C("c", "text", 65535), "VARCHAR(65535)", "LONGTEXT"),  # longer
        (C("c", "mediumtext", 16777215), "VARCHAR(16777215)", "LONGTEXT"),
        (C("c", "longtext", 4294967295), "VARCHAR(4294967295)", "LONGTEXT"),
        (C("c", "enum", 8), "VARCHAR(8)", "VARCHAR(8)"),  # any value
        (C("c", "set", 12), "VARCHAR(12)", "VARCHAR(12)"),
        (C("c", "binary", 16), "BINARY(16)", "BINARY(16)"),
        (C("c", "varbinary", 16), "VARBINARY(16)", "VARBINARY(16)"),
        (C("c", "tinyblob", 255), "VARBINARY(255)", "VARBINARY(255)"),
        (C("c", "blob", 65535), "VARBINARY(65535)", "LONGBLOB"),  # longer
        (C("c", "mediumblob", 16777215), "VARBINARY(16777215)", "LONGBLOB"),
        (C("c", "longblob", 4294967295), "VARBINARY(4294967295)", "LONGBLOB"),
        (C("c", "date"), "DATE", "DATE"),
        (C("c", "time", seconds=0), "TIME(0)", "TIME(0)"),
        (C("c", "datetime", seconds=6), "TIMESTAMP", "DATETIME(6)"),
        (
            C("c", "timestamp", seconds=0),
            "TIMESTAMP(0) WITH TIME ZONE",
            "TIMESTAMP(0)",
        ),
        (C("c", "json"), "JSON", "JSON"),
    ],
    "postgresql": [
        (C("c", "smallint"), "SMALLINT", "SMALLINT"),
        (C("c", "int2"), "SMALLINT", "SMALLINT"),
        (C("c", "integer"), "INTEGER", "INTEGER"),
        (C("c", "int4"), "INTEGER", "INTEGER"),
        (C("c", "bigint"), "BIGINT", "BIGINT"),
        (C("c", "int8"), "BIGINT", "BIGINT"),
        (C("c", "oid"), "BIGINT", "BIGINT"),  # 4 bytes, unsigned
        (C("c", "numeric", None, 10, 2), "DECIMAL(10, 2)", "DECIMAL(10, 2)"),
        # PostgreSQL's scale can be negative, or over the precision.
        (C("c", "numeric", None, 5, -2), "DECIMAL(7, 0)", "DECIMAL(7, 0)"),
        (C("c", "numeric", None, 2, 4), "DECIMAL(4, 4)", "DECIMAL(4, 4)"),
        (C("c", "real"), "REAL", "REAL"),
        (C("c", "float4"), "REAL", "REAL"),
        (C("c", "double precision"), "DOUBLE PRECISION", "DOUBLE PRECISION"),
        (C("c", "float8"), "DOUBLE PRECISION", "DOUBLE PRECISION"),
        (C("c", "boolean"), "BOOLEAN", "BOOLEAN"),
        (C("c", "bool"), "BOOLEAN", "BOOLEAN"),
        (C("c", "character", 3), "CHAR(3)", "CHAR(3)"),
        (C("c", "bpchar"), "VARCHAR", "TEXT"),  # CHAR of any length
        (C("c", "character varying", 20), "VARCHAR(20)", "VARCHAR(20)"),
        (C("c", "varchar"), "VARCHAR", "TEXT"),
        (C("c", "text"), "VARCHAR", "TEXT"),
        (C("c", "citext"), "VARCHAR", "TEXT"),
        (C("c", "name"), "VARCHAR", "TEXT"),  # up to 63 bytes
        # As text, which holds any value.
        (C("c", "xml"), "VARCHAR", "TEXT"),
        (C("c", "inet"), "VARCHAR", "TEXT"),
        (C("c", "cidr"), "VARCHAR", "TEXT"),
        (C("c", "macaddr"), "VARCHAR", "TEXT"),
        (C("c", "macaddr8"), "VARCHAR", "TEXT"),
        (C("c", "uuid"), "CHAR(36)", "CHAR(36)"),
        (C("c", "bit", 8), "CHAR(8)", "CHAR(8)"),
        (C("c", "bit varying", 8), "VARCHAR(8)", "VARCHAR(8)"),
        (C("c", "varbit"), "VARCHAR", "TEXT"),
        (C("c", "bytea"), "VARBINARY", "BYTEA"),
        (C("c", "date"), "DATE", "DATE"),
        (C("c", "time without time zone", seconds=6), "TIME", "TIME"),
        (C("c", "time", seconds=0), "TIME(0)", "TIME(0)"),
        (C("c", "timestamp without time zone", seconds=6), "TIMESTAMP", "TIMESTAMP"),
        (C("c", "timestamp", seconds=3), "TIMESTAMP(3)", "TIMESTAMP(3)"),
        (
            C("c", "timestamp with time zone", seconds=3),
            "TIMESTAMP(3) WITH TIME ZONE",
            "TIMESTAMP(3) WITH TIME ZONE",
        ),
        (
            C("c", "timestamptz"),
            "TIMESTAMP WITH TIME ZONE",
            "TIMESTAMP WITH TIME ZONE",
        ),
        (C("c", "interval"), "INTERVAL", "INTERVAL"),
        (C("c", "json"), "JSON", "JSON"),
        (C("c", "jsonb"), "JSON", "JSON"),  # keeps repeated keys
        (C("c", "integer[]"), "INTEGER ARRAY", "INTEGER[]"),
        (
            C("c", "numeric[]", None, 10, 2),
            "DECIMAL(10, 2) ARRAY",
            "DECIMAL(10, 2)[]",
        ),
    ],
    "mssql": [
        (C("c", "bit"), "BOOLEAN", "BIT"),
        (C("c", "tinyint"), "SMALLINT", "SMALLINT"),  # 1 byte
        (C("c", "smallint"), "SMALLINT", "SMALLINT"),
        (C("c", "int"), "INTEGER", "INT"),
        (C("c", "bigint"), "BIGINT", "BIGINT"),
        (C("c", "decimal", None, 10, 2), "DECIMAL(10, 2)", "DECIMAL(10, 2)"),
        (C("c", "numeric", None, 38, 0), "DECIMAL(38, 0)", "DECIMAL(38, 0)"),
        (C("c", "money", None, 19, 4), "DECIMAL(19, 4)", "DECIMAL(19, 4)"),
        (C("c", "smallmoney", None, 10, 4), "DECIMAL(10, 4)", "DECIMAL(10, 4)"),
        (C("c", "real", precision=24), "REAL", "REAL"),
        (C("c", "float", precision=53), "DOUBLE PRECISION", "FLOAT"),
        # Any character, not only the collation's.
        (C("c", "char", 3), "CHAR(3)", "NCHAR(3)"),
        (C("c", "nchar", 3), "CHAR(3)", "NCHAR(3)"),
        (C("c", "varchar", 20), "VARCHAR(20)", "NVARCHAR(20)"),
        (C("c", "varchar", 8000), "VARCHAR(8000)", "NVARCHAR(MAX)"),
        (C("c", "nvarchar", 20), "VARCHAR(20)", "NVARCHAR(20)"),
        (C("c", "nvarchar", -1), "VARCHAR", "NVARCHAR(MAX)"),
        (C("c", "sysname", 128), "VARCHAR(128)", "NVARCHAR(128)"),
        (C("c", "text", 2147483647), "VARCHAR(2147483647)", "NVARCHAR(MAX)"),
        (C("c", "ntext", 1073741823), "VARCHAR(1073741823)", "NVARCHAR(MAX)"),
        (C("c", "xml", -1), "VARCHAR", "NVARCHAR(MAX)"),  # as text
        (C("c", "json"), "JSON", "NVARCHAR(MAX)"),  # SQL Server 2025 has the type
        (C("c", "uniqueidentifier"), "CHAR(36)", "NCHAR(36)"),  # as text
        (C("c", "binary", 16), "BINARY(16)", "BINARY(16)"),
        (C("c", "varbinary", 16), "VARBINARY(16)", "VARBINARY(16)"),
        (C("c", "varbinary", -1), "VARBINARY", "VARBINARY(MAX)"),
        (C("c", "image", 2147483647), "VARBINARY(2147483647)", "VARBINARY(MAX)"),
        (C("c", "timestamp"), "BINARY(8)", "BINARY(8)"),
        (C("c", "rowversion"), "BINARY(8)", "BINARY(8)"),
        (C("c", "date"), "DATE", "DATE"),
        (C("c", "time", seconds=3), "TIME(3)", "TIME(3)"),
        (C("c", "smalldatetime"), "TIMESTAMP(0)", "DATETIME2(0)"),
        (C("c", "datetime", seconds=3), "TIMESTAMP(3)", "DATETIME2(3)"),
        (C("c", "datetime2", seconds=6), "TIMESTAMP", "DATETIME2(6)"),
        (
            C("c", "datetimeoffset", seconds=0),
            "TIMESTAMP(0) WITH TIME ZONE",
            "DATETIMEOFFSET(0)",
        ),
    ],
    "sqlite": [
        *(
            (C("c", name), "BIGINT", "INTEGER")
            for name in ("int", "integer", "tinyint", "smallint", "mediumint", "bigint")
        ),
        *(
            (C("c", name), "DOUBLE PRECISION", "REAL")
            for name in ("real", "float", "double", "double precision")
        ),
        *(
            (C("c", name, 20), "VARCHAR", "TEXT")
            for name in (
                "text",
                "clob",
                "char",
                "character",
                "nchar",
                "varchar",
                "nvarchar",
            )
        ),
        (C("c", "decimal", None, 10, 2), "DECIMAL(10, 2)", "DECIMAL(10, 2)"),
        (C("c", "numeric", None, 20, 2), "DECIMAL(20, 2)", "TEXT"),  # every digit
        (C("c", "blob"), "VARBINARY", "BLOB"),
        (C("c", "boolean"), "BOOLEAN", "BOOLEAN"),
        (C("c", "bool"), "BOOLEAN", "BOOLEAN"),
        (C("c", "date"), "DATE", "DATE"),
        (C("c", "time"), "TIME", "TIME"),
        (C("c", "datetime"), "TIMESTAMP", "TIMESTAMP"),
        (C("c", "timestamp"), "TIMESTAMP", "TIMESTAMP"),
        (
            C("c", "timestamp with time zone"),
            "TIMESTAMP WITH TIME ZONE",
            "TIMESTAMP",  # in UTC
        ),
        (C("c", "json"), "JSON", "JSON"),
    ],
    "ingres": [
        (C("c", "integer", 1), "SMALLINT", "SMALLINT"),  # 1 byte
        (C("c", "integer", 2), "SMALLINT", "SMALLINT"),
        (C("c", "integer", 4), "INTEGER", "INTEGER"),
        (C("c", "integer", 8), "BIGINT", "BIGINT"),
        (C("c", "tinyint"), "SMALLINT", "SMALLINT"),
        (C("c", "smallint"), "SMALLINT", "SMALLINT"),
        (C("c", "bigint"), "BIGINT", "BIGINT"),
        (C("c", "float", 4), "REAL", "FLOAT8"),  # 8 bytes
        (C("c", "float", 8), "DOUBLE PRECISION", "FLOAT8"),
        (C("c", "decimal", None, 10, 2), "DECIMAL(10, 2)", "DECIMAL(10, 2)"),
        (C("c", "money", 8), "DECIMAL(14, 2)", "DECIMAL(14, 2)"),
        (C("c", "boolean", 1), "BOOLEAN", "BOOLEAN"),
        (C("c", "c", 3), "CHAR(3)", "VARCHAR(3)"),
        (C("c", "char", 3), "CHAR(3)", "VARCHAR(3)"),
        (C("c", "nchar", 3), "CHAR(3)", "VARCHAR(3)"),
        (C("c", "varchar", 20), "VARCHAR(20)", "VARCHAR(20)"),
        (C("c", "text", 20), "VARCHAR(20)", "VARCHAR(20)"),
        (C("c", "nvarchar", 20), "VARCHAR(20)", "VARCHAR(20)"),
        # Not wider: Vector tables have no LONG type (debussy...actian.types).
        (C("c", "long varchar", 0), "VARCHAR", "VARCHAR(4000)"),
        (C("c", "long nvarchar", 0), "VARCHAR", "VARCHAR(4000)"),
        (C("c", "long byte", 0), "VARBINARY", "VARBYTE(4000)"),
        (C("c", "byte", 16), "BINARY(16)", "VARBYTE(16)"),
        (C("c", "binary", 16), "BINARY(16)", "VARBYTE(16)"),
        (C("c", "varbyte", 16), "VARBINARY(16)", "VARBYTE(16)"),
        (C("c", "byte varying", 16), "VARBINARY(16)", "VARBYTE(16)"),
        (C("c", "varbinary", 16), "VARBINARY(16)", "VARBYTE(16)"),
        (C("c", "ansidate", 4), "DATE", "ANSIDATE"),
        (C("c", "time", seconds=0), "TIME(0)", "TIME(0)"),
        (C("c", "time without time zone", seconds=6), "TIME", "TIME(6)"),
        (C("c", "timestamp", seconds=6), "TIMESTAMP", "TIMESTAMP"),
        (
            C("c", "timestamp without time zone", seconds=3),
            "TIMESTAMP(3)",
            "TIMESTAMP(3)",
        ),
        (
            C("c", "timestamp with time zone", seconds=6),
            "TIMESTAMP WITH TIME ZONE",
            "TIMESTAMP WITH TIME ZONE",
        ),
        (
            C("c", "timestamp with local time zone", seconds=0),
            "TIMESTAMP(0) WITH TIME ZONE",
            "TIMESTAMP(0) WITH TIME ZONE",
        ),
        (
            C("c", "interval year to month"),
            "INTERVAL YEAR TO MONTH",
            "INTERVAL YEAR TO MONTH",
        ),
        (
            C("c", "interval day to second"),
            "INTERVAL DAY TO SECOND",
            "INTERVAL DAY TO SECOND",
        ),
        (C("c", "uuid", 16), "CHAR(36)", "VARCHAR(36)"),  # as text
        (C("c", "ipv4", 4), "VARCHAR(15)", "VARCHAR(15)"),
        (C("c", "ipv6", 16), "VARCHAR(45)", "VARCHAR(45)"),
    ],
}


@pytest.mark.parametrize(
    ("database", "column", "iso", "native"),
    [
        pytest.param(database, *case, id=f"{database}-{case[0].type}-{number}")
        for database, cases in ROUND_TRIPS.items()
        for number, case in enumerate(cases)
    ],
)
def test_a_native_type_comes_back_the_same_or_wider_from_iso(
    database, column, iso, native
):
    entry = rdbms_routing.find(database)
    assert entry.iso_type(column) == iso
    assert str(types.parse(iso)) == iso
    assert entry.column_type({"name": "c", "type": iso}) == native


@pytest.mark.parametrize(
    ("database", "module"),
    [
        ("mysql", mysql_types),
        ("postgresql", postgresql_types),
        ("mssql", mssql_types),
        ("sqlite", sqlite_types),
        ("ingres", actian_types),
    ],
)
def test_the_round_trip_covers_every_native_type(database, module):
    tested = {case[0].type for case in ROUND_TRIPS[database]}
    sizes = {
        name
        for by_size in getattr(module, "SIZED_TYPES", {}).values()
        for name in by_size.values()
    }
    assert set(module.ISO_TYPES) - sizes <= tested
    unsigned = (
        {f"{name} unsigned" for name in module.UNSIGNED_ISO_TYPES}
        if (database == "mysql")
        else set()
    )
    assert unsigned - {"int unsigned"} <= tested


@pytest.mark.parametrize(
    ("database", "column", "reason"),
    [
        ("postgresql", C("c", "numeric"), "without a precision"),
        ("postgresql", C("c", "numeric[]"), "without a precision"),
        ("postgresql", C("c", "money"), "lc_monetary"),
        ("postgresql", C("c", "tsvector"), "no iso type for tsvector"),
        ("postgresql", C("c", "time with time zone"), "no iso type"),
        ("mysql", C("c", "geometry"), "no iso type for geometry"),
        ("mssql", C("c", "sql_variant"), "a type of its own"),
        ("mssql", C("c", "geography"), "no iso type"),
        ("sqlite", C("c", "decimal"), "without a precision"),
        ("sqlite", C("c", ""), "no iso type"),
        ("ingres", C("c", "ingresdate"), "INGRESDATE holds"),
        ("ingres", C("c", "date"), "as the server is set"),
    ],
)
def test_a_native_type_without_a_safe_iso_type_says_so(database, column, reason):
    with pytest.raises(ValueError, match=f"Column c: .*{reason}"):
        rdbms_routing.find(database).iso_type(column)


@pytest.mark.parametrize(
    ("database", "native", "iso", "back"),
    [
        ("mssql", "time", "TIME(7)", "TIME(7)"),
        ("mssql", "datetime2", "TIMESTAMP(7)", "DATETIME2(7)"),
        (
            "mssql",
            "datetimeoffset",
            "TIMESTAMP(7) WITH TIME ZONE",
            "DATETIMEOFFSET(7)",
        ),
        ("ingres", "timestamp", "TIMESTAMP(9)", "TIMESTAMP(9)"),
    ],
)
def test_fractional_seconds_finer_than_microseconds_round_trip(
    database, native, iso, back, caplog
):
    entry = rdbms_routing.find(database)
    seconds = 9 if database == "ingres" else 7
    assert entry.iso_type(NativeColumn("c", native, seconds=seconds)) == iso
    assert entry.column_type({"name": "c", "type": iso}) == back
    assert not caplog.records


@pytest.mark.parametrize(
    ("database", "native"),
    [
        ("mysql", "DATETIME(6)"),
        ("postgresql", "TIMESTAMP"),
        ("mssql", "DATETIME2(7)"),
    ],
)
def test_a_database_drops_the_digits_it_does_not_hold_with_a_warning(
    database, native, caplog
):
    entry = rdbms_routing.find(database)
    assert entry.column_type({"name": "c", "type": "TIMESTAMP(9)"}) == native
    assert "Column c: TIMESTAMP(9) has 9 digits" in caplog.text


@pytest.mark.parametrize(
    ("database", "column", "reason"),
    [
        *(
            (name, {"type": "ROW"}, "no (nested|type)")
            for name in ("mysql", "mssql", "sqlite", "postgresql", "ingres")
        ),
        ("mysql", {"type": "INTEGER ARRAY"}, "no nested"),
        ("mysql", {"type": "DATE", "mode": "REPEATED"}, "no nested"),
        ("mysql", {"type": "INTERVAL"}, "no type for INTERVAL"),
        ("mysql", {"type": "DECIMAL(66, 2)"}, "at most 65 digits"),
        ("mysql", {"type": "DECIMAL(60, 31)"}, "at most 30 digits after"),
        ("mssql", {"type": "DECIMAL(39, 2)"}, "at most 38 digits"),
        ("mssql", {"type": "INTERVAL"}, "no type for INTERVAL"),
        ("sqlite", {"type": "INTERVAL"}, "no type for INTERVAL"),
        ("postgresql", {"type": "DECIMAL(1001, 2)"}, "at most 1000 digits"),
    ],
)
def test_an_iso_type_a_database_lacks_is_an_error(database, column, reason):
    with pytest.raises(ValueError, match=f"Column c: .*{reason}"):
        rdbms_routing.find(database).column_type({"name": "c", **column})


def test_iso_lengths_over_the_databases_limits_take_the_unbounded_type():
    for database, iso, native in (
        ("mysql", "CHAR(256)", "VARCHAR(256)"),
        ("mysql", "BINARY(256)", "VARBINARY(256)"),
        ("mysql", "VARCHAR(16384)", "LONGTEXT"),
        ("mssql", "CHAR(4001)", "NVARCHAR(MAX)"),
        ("mssql", "BINARY(8001)", "VARBINARY(MAX)"),
        ("postgresql", "VARCHAR(10485761)", "TEXT"),
    ):
        assert rdbms_routing.find(database).column_type({"type": iso}) == native
    column = {"type": "INTEGER", "mode": "REPEATED"}
    assert rdbms_routing.find("postgresql").column_type(column) == "INTEGER[]"


def test_sqlite_creates_a_table_with_the_types_of_the_map():
    import sqlite3

    entry = rdbms_routing.find("sqlite")
    names = [case[1] for case in ROUND_TRIPS["sqlite"]]
    columns = ", ".join(
        f"c{i} {entry.column_type({'type': iso})}" for i, iso in enumerate(names)
    )
    with sqlite3.connect(":memory:") as connection:
        connection.execute(f"CREATE TABLE t ({columns})")
        found = connection.execute("PRAGMA table_info(t)").fetchall()
    assert len(found) == len(names)


def test_sqlalchemy_reads_the_sqlite_types_back():
    """It takes a type it does not know for a number, and then writes no time to it."""
    from sqlalchemy.dialects.sqlite.base import SQLiteDialect

    entry = rdbms_routing.find("sqlite")
    for iso in ("TIMESTAMP", "TIMESTAMP WITH TIME ZONE"):
        found = SQLiteDialect()._resolve_type_affinity(entry.column_type({"type": iso}))
        assert found.__visit_name__ == "TIMESTAMP"


def test_a_destination_is_a_database_with_an_upsert():
    assert rdbms_routing.destination("sqlserver") is rdbms_routing.find("mssql")
    for name in ("ingres", "nosuchdb"):
        with pytest.raises(ValueError, match=f"'{name}' is not a database to write"):
            rdbms_routing.destination(name)


def test_the_entries_are_the_modules_the_providers_declare():
    for name, module in rdbms_routing.registered().items():
        assert rdbms_routing.find(name) is import_module(module)
