"""What each database says of its tables and of a query's columns (``tables``, ``describe``)."""

import datetime as dt
from decimal import Decimal
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine

from debussy.core.contracts.types import NativeColumn
from debussy.engine.pandas.rdbms import make_read_only
from debussy.provider.database import adds_nulls, table_columns_of
from debussy.provider.database.mysql import catalog as mysql_catalog
from debussy.provider.database.postgresql import catalog as postgresql_catalog
from debussy.routing import rdbms


@pytest.mark.parametrize("name", ["ingres", "mssql", "mysql", "postgresql", "sqlite"])
def test_every_entry_reads_its_catalog(name):
    entry = rdbms.find(name)
    for function in ("tables", "describe", "quote"):
        assert callable(getattr(entry, function))
    assert hasattr(entry, "open_source") == hasattr(entry, "read_query")


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("SELECT * FROM orders", (["orders"], None)),
        (
            'SELECT id, "Name" FROM s."My Orders" o',
            (["s", "My Orders"], {"id", "name"}),
        ),
        (
            "SELECT o.id, upper(x, y) AS name, a AS b FROM orders AS o "
            "WHERE at >= 'from x'",
            (["orders"], {"id"}),
        ),
        ("SELECT id FROM a JOIN b ON a.id = b.id", ([], set())),
        ("SELECT id FROM a UNION SELECT id FROM b", ([], set())),
        ("SELECT id FROM (SELECT 1 AS id FROM a) AS q", ([], set())),
        ("SELECT id FROM a GROUP BY id", ([], set())),
    ],
)
def test_the_table_a_simple_query_reads(query, expected):
    assert table_columns_of(query) == expected


def test_what_adds_nulls_to_a_column():
    assert adds_nulls("SELECT a.id FROM a LEFT join b ON a.id = b.id")
    assert not adds_nulls("SELECT 'JOIN' AS word FROM a")


@pytest.fixture
def sqlite(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'shop.db'}")
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer VARCHAR(40) NOT NULL,"
            " total DECIMAL(10, 2), odd, updated_at TIMESTAMP)"
        )
    with engine.connect() as connection:
        make_read_only(connection)
        yield connection
    engine.dispose()


def test_sqlite_describes_a_table(sqlite):
    entry = rdbms.find("sqlite")
    assert entry.tables(sqlite) == ["orders"]
    assert entry.quote(sqlite, "order") == '"order"'
    columns = entry.describe(sqlite, "SELECT * FROM orders")
    assert columns == [
        NativeColumn("id", "INTEGER", nullable=False),
        NativeColumn("customer", "VARCHAR", length=40, nullable=False),
        NativeColumn("total", "DECIMAL", precision=10, scale=2),
        NativeColumn("odd", "a column without a type"),
        NativeColumn("updated_at", "TIMESTAMP"),
    ]
    # The session is read-only again.
    assert sqlite.exec_driver_sql("PRAGMA query_only").scalar() == 1


def test_sqlite_does_not_guess_an_expression(sqlite):
    columns = rdbms.find("sqlite").describe(
        sqlite, "SELECT upper(customer) AS customer, total FROM orders -- the end"
    )
    assert [(c.name, c.type, c.nullable) for c in columns] == [
        ("customer", "a column without a type", True),
        ("total", "DECIMAL", True),
    ]


def test_sqlite_stays_read_only_after_a_query_that_fails(sqlite):
    with pytest.raises(Exception, match="no such column"):
        rdbms.find("sqlite").describe(sqlite, "SELECT nope FROM orders")
    assert sqlite.exec_driver_sql("PRAGMA query_only").scalar() == 1


class FakeConnection:
    """A SQLAlchemy connection that gives the results of its ``answers`` in order."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.statements = []

    def execute(self, statement, parameters=None):
        self.statements.append((str(statement), parameters))
        return self.answers.pop(0)

    def exec_driver_sql(self, statement):
        return self.execute(statement)


def result(rows):
    first = rows[0] if rows else None
    return SimpleNamespace(
        fetchall=lambda: rows,
        fetchone=lambda: first,
        scalar=lambda: first[0] if first else None,
        __iter__=None,
    )


def field(name, code, length=0, scale=0, flags=0, charset=63, origin=None):
    table, column = origin or ("", "")
    return SimpleNamespace(
        name=name,
        type_code=code,
        length=length,
        scale=scale,
        flags=flags,
        charsetnr=charset,
        org_table=table,
        org_name=column,
        db=b"shop" if table else b"",
    )


def test_mysql_describes_columns_of_a_table_and_expressions():
    unsigned, not_null = 32, 1
    fields = [
        field("id", 8, 20, flags=unsigned | not_null, origin=("orders", "id")),
        field("note", 252, 262140, charset=255, origin=("orders", "note")),
        field("up", 253, 200, charset=255),
        field("raw", 253, 16),
        field("half", 246, 14, 3),
        field("positive", 246, 5, 0, flags=unsigned),
        field("at", 12, 23, 3),
        field("count", 8, 21, flags=not_null),
    ]
    cursor = SimpleNamespace(_result=SimpleNamespace(fields=fields))
    catalog = [
        ("shop", "orders", "id", "bigint", "bigint unsigned", *(None, 20, 0, None), ""),
        (
            "shop",
            "orders",
            "note",
            b"text",
            b"text",
            *(65535, None, None, None),
            b"Why",
        ),
    ]
    connection = FakeConnection(SimpleNamespace(cursor=cursor), result([(4,)]), catalog)
    assert mysql_catalog.describe(connection, "SELECT 1") == [
        NativeColumn("id", "bigint unsigned", None, 20, 0, nullable=False),
        NativeColumn("note", "text", comment="Why"),
        NativeColumn("up", "varchar", 50),
        NativeColumn("raw", "varbinary", 16),
        NativeColumn("half", "decimal", None, 12, 3),
        NativeColumn("positive", "decimal", None, 5, 0),
        NativeColumn("at", "datetime", seconds=3),
        NativeColumn("count", "bigint", nullable=False),
    ]
    assert "LIMIT 0" in connection.statements[0][0]


def test_the_catalog_of_another_driver_is_an_error():
    cursor = SimpleNamespace()
    for catalog in (mysql_catalog, postgresql_catalog):
        with pytest.raises(ValueError, match="are read with"):
            catalog.describe(FakeConnection(SimpleNamespace(cursor=cursor)), "SELECT 1")


@pytest.mark.parametrize(
    ("kind", "modifier", "expected"),
    [
        ("character varying", 54, {"length": 50}),
        ("character varying[]", 13, {"length": 9}),
        ("bit varying", 5, {"length": 5}),
        ("numeric", (12 << 16 | 3) + 4, {"precision": 12, "scale": 3}),
        ("numeric", (3 << 16 | (-2 & 0x7FF)) + 4, {"precision": 3, "scale": -2}),
        ("timestamp without time zone", 3, {"seconds": 3}),
        ("numeric", -1, {}),
        ("interval", 0x7FFFFFFF, {}),
    ],
)
def test_postgresql_type_modifiers(kind, modifier, expected):
    assert postgresql_catalog._parameters(kind, modifier) == expected


@pytest.mark.parametrize(
    ("query", "nullable"),
    [("SELECT id FROM a", False), ("SELECT a.id FROM b LEFT JOIN a USING (k)", True)],
)
def test_postgresql_describes_a_column_of_a_table(query, nullable):
    pgresult = SimpleNamespace(
        nfields=1,
        fname=lambda at: b"id",
        ftype=lambda at: 23,
        fmod=lambda at: -1,
        ftable=lambda at: 16400,
        ftablecol=lambda at: 1,
    )
    connection = FakeConnection(
        SimpleNamespace(cursor=SimpleNamespace(pgresult=pgresult)),
        result([("integer",)]),
        result([(True, "The id")]),
    )
    assert postgresql_catalog.describe(connection, query) == [
        NativeColumn("id", "integer", nullable=nullable, comment="The id")
    ]


def test_sql_server_describes_a_query_without_running_it():
    connection = FakeConnection(
        result(
            [
                ("name", "nvarchar(50)", 100, 0, 0, False, None, "The name"),
                ("body", "nvarchar(max)", -1, 0, 0, True, None, None),
                ("total", "decimal(12,3)", 9, 12, 3, True, None, None),
                ("at", "datetime2(7)", 8, 27, 7, True, None, None),
                ("owner", "sysname", 256, 0, 0, False, None, None),
            ]
        )
    )
    entry = rdbms.find("mssql")
    columns = entry.describe(connection, "SELECT name FROM t WHERE a = 'x'")
    assert columns[0] == NativeColumn(
        "name", "nvarchar", 50, 0, 0, 0, False, "The name"
    )
    assert [entry.iso_type(column) for column in columns] == [
        "VARCHAR(50)",
        "VARCHAR",
        "DECIMAL(12, 3)",
        "TIMESTAMP(7)",
        "VARCHAR(128)",
    ]
    assert "a = ''x''" in connection.statements[0][0]


def test_sql_server_says_why_a_query_is_not_valid():
    row = (None, None, 0, 0, 0, None, "Invalid column name 'nope'.", None)
    with pytest.raises(ValueError, match="Invalid column name 'nope'"):
        rdbms.find("mssql").describe(FakeConnection(result([row])), "SELECT nope")


class Ingres:
    """A DB-API connection to an Ingres with the table ``orders``."""

    def __init__(self, description, owners=("shop",)):
        self.description = None
        self.columns = description
        self.owners = owners
        self.statements = []
        self.rows = []

    def cursor(self):
        return self

    def close(self):
        """Nothing to close."""

    def fetchall(self):
        return self.rows

    def execute(self, sql):
        self.statements.append(sql)
        if sql.startswith("SELECT * FROM ("):
            self.description = self.columns
        elif "FROM iicolumns" in sql:
            self.rows = [
                (f"{owner}   ", *column)
                for owner in self.owners
                for column in (
                    ("id      ", "INTEGER ", 8, 0, "N"),
                    ("total   ", "DECIMAL ", 10, 2, "Y"),
                    ("shipped ", "INGRESDATE", 0, 0, "Y"),
                )
            ]
        elif "iidb_subcomments" in sql:
            self.rows = [("total  ", "short", "The order's total")]
        elif "FROM iitables" in sql:
            self.rows = [("orders  ",), ("clients ",)]


#: As pyodbc describes them: name, Python type, size, size, precision, scale, nullable.
ODBC = [
    ("id", int, None, 19, 19, 0, False),
    ("total", Decimal, None, 10, 10, 2, True),
    ("shipped", dt.datetime, None, 29, 29, 9, True),
]


def test_ingres_describes_a_table_from_its_catalog():
    entry = rdbms.find("ingres")
    connection = Ingres(ODBC)
    columns = entry.describe(
        connection, 'SELECT "id", "total", "shipped" FROM "orders"'
    )
    assert columns == [
        NativeColumn("id", "integer", length=8, nullable=False),
        NativeColumn(
            "total", "decimal", None, 10, 2, 2, True, comment="The order's total"
        ),
        NativeColumn("shipped", "ingresdate", length=0, seconds=9),
    ]
    assert entry.iso_type(columns[0]) == "BIGINT"
    with pytest.raises(ValueError, match="INGRESDATE"):
        entry.iso_type(columns[2])


@pytest.mark.parametrize(
    ("query", "owners"),
    [
        ("SELECT id, total, shipped FROM a JOIN b ON a.k = b.k", ("shop",)),
        ("SELECT * FROM orders", ("shop", "other")),
    ],
)
def test_ingres_describes_other_queries_with_the_driver(query, owners):
    entry = rdbms.find("ingres")
    columns = entry.describe(Ingres(ODBC, owners), query)
    assert [entry.iso_type(column) for column in columns] == [
        "BIGINT",
        "DECIMAL(10, 2)",
        "TIMESTAMP(9)",
    ]


def test_ingres_columns_without_the_right_to_read_their_comments():
    class Denied(Ingres):
        def execute(self, sql):
            if "iidb_subcomments" in sql:
                raise RuntimeError("no right")
            super().execute(sql)

    query = "SELECT id, total, shipped FROM orders"
    columns = rdbms.find("ingres").describe(Denied(ODBC), query)
    assert [column.comment for column in columns] == [None, None, None]
    assert columns[2].type == "ingresdate"


def test_ingres_lists_the_tables_of_the_user_or_a_schema():
    entry = rdbms.find("ingres")
    connection = Ingres(ODBC)
    assert entry.tables(connection) == ["clients", "orders"]
    assert "table_owner = USER" in connection.statements[-1]
    entry.tables(connection, "o'shop")
    assert "table_owner = 'o''shop'" in connection.statements[-1]
    assert entry.quote(connection, 'a"b') == '"a""b"'


def test_the_ingres_source_is_read_only(monkeypatch):
    from debussy.provider.platform.actian import connection as actian

    fake = Ingres(ODBC)
    monkeypatch.setattr(actian, "connect", lambda settings, database: fake)
    assert actian.open_source({}, "shop") is fake
    assert fake.statements == [actian.READ_ONLY_SESSION]


def test_an_ingres_session_that_cannot_be_read_only_is_closed(monkeypatch):
    from debussy.provider.platform.actian import connection as actian

    class Refusing(Ingres):
        closed = 0

        def close(self):
            self.closed += 1

        def execute(self, sql):
            raise RuntimeError("no")

    fake = Refusing(ODBC)
    monkeypatch.setattr(actian, "connect", lambda settings, database: fake)
    with pytest.raises(RuntimeError, match="no"):
        actian.open_source({}, "shop")
    assert fake.closed == 2  # the cursor and the connection


@pytest.mark.parametrize(
    ("database", "table", "schema", "name"),
    [
        ("mysql", "`my-shop`.`my.orders`", "my-shop", "my.orders"),
        ("mssql", "[shop].[dbo].[Orders]]Today]", "shop.dbo", "Orders]Today"),
        ("mssql", "orders", None, "orders"),
    ],
)
def test_table_comments_through_the_inspector(
    monkeypatch, database, table, schema, name
):
    calls = []

    def comment(table_name, schema=None):
        calls.append((schema, table_name))
        return {"text": "The orders"}

    inspector = SimpleNamespace(get_table_comment=comment)
    monkeypatch.setattr("sqlalchemy.inspect", lambda connection: inspector)
    assert rdbms.find(database).table_comment(object(), table) == "The orders"
    assert calls == [(schema, name)]


def test_postgresql_resolves_a_name_as_written():
    connection = FakeConnection(result([("Paid orders",)]))
    table = 'Shop."Orders.Té"'
    assert rdbms.find("postgresql").table_comment(connection, table) == "Paid orders"
    [(sql, params)] = connection.statements
    assert "to_regclass" in sql
    assert params == {"table": table}


@pytest.mark.parametrize(
    ("remarks", "expected"),
    [
        ([("short  ", "The orders")], "The orders"),
        ([("short  ", "")], "short"),
        ([(None, None)], None),
        ([("A", ""), ("B", "")], None),
    ],
)
def test_ingres_reads_only_an_unambiguous_table_comment(remarks, expected):
    class Catalog(Ingres):
        def execute(self, sql):
            self.statements.append(sql)
            self.rows = remarks

    connection = Catalog(ODBC)
    assert (
        rdbms.find("ingres").table_comment(connection, '"shop"."o\'rders"') == expected
    )
    [sql] = connection.statements
    assert "iidb_comments" in sql
    assert "'o''rders'" in sql
    assert "'shop'" in sql
