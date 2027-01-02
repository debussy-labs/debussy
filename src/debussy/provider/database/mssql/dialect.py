"""The entry of SQL Server in the database registry (``debussy.routing.rdbms``)."""

from debussy.provider.database import quote, split_key, table_comment, tables
from debussy.provider.database.mssql.catalog import describe
from debussy.provider.database.mssql.times import exact_times
from debussy.provider.database.mssql.types import column_type, iso_type

__all__ = [
    "column_type",
    "describe",
    "exact_times",
    "iso_type",
    "quote",
    "table_comment",
    "tables",
]

ALIASES = ("sqlserver",)
PORT = 1433
#: pymssql (``debussy[mssql]``), which needs no ODBC driver.
DRIVER = "mssql+pymssql"
JDBC = (
    "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    "jdbc:sqlserver://{host}:{jdbc_port|port};databaseName={database}{jdbc_options|}",
)
JDBC_ARTIFACT = "com.microsoft.sqlserver:mssql-jdbc"
#: SQL Server has no read-only session: grant the user only ``SELECT``.
READ_ONLY_SESSION = None
LIMIT_ROWS = "SET ROWCOUNT {limit}"
#: A ``DATETIME`` reads a plain text as the login's language orders the day and the month.
TIMESTAMP_LITERAL = "CAST('{value}' AS DATETIME2)"


def upsert_statement(table, columns: list[str], source=None):
    """A ``MERGE`` into ``table`` by its primary key.

    Without a ``source`` table it has one bound parameter per column, ``p0``, ``p1``...
    in the order of ``columns`` (``upsert_parameters`` builds them). pymssql writes their
    values into the SQL, and SQL Server would compile a plan for every row. So the
    ``MERGE`` runs in ``sp_executesql``, with parameters of its own, and one plan serves
    every row. SQLAlchemy has no MERGE construct, so the statement is text with quoted
    identifiers.
    """
    from sqlalchemy import text
    from sqlalchemy.dialects import mssql

    quote = mssql.dialect().identifier_preparer
    keys, updated = split_key(table, columns)
    names = ", ".join(quote.quote(column) for column in columns)
    if source is None:
        values = ", ".join(f"@p{index}" for index in range(len(columns)))
        rows = f"(VALUES ({values})) AS source ({names})"
    else:
        rows = f"{quote.format_table(source)} AS source"
    match = " AND ".join(
        f"target.{quote.quote(key)} = source.{quote.quote(key)}" for key in keys
    )
    sql = (
        f"MERGE INTO {quote.format_table(table)} WITH (HOLDLOCK) AS target "
        f"USING {rows} ON {match}"
    )
    if updated:
        sets = ", ".join(
            f"target.{quote.quote(c)} = source.{quote.quote(c)}" for c in updated
        )
        sql += f" WHEN MATCHED THEN UPDATE SET {sets}"
    inserted = ", ".join(f"source.{quote.quote(column)}" for column in columns)
    sql += f" WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({inserted});"
    if source is not None:
        return text(sql)
    declared = ", ".join(
        f"@p{index} {_parameter_type(table.columns[column])}"
        for index, column in enumerate(columns)
    )
    bound = ", ".join(f"@p{index} = :p{index}" for index in range(len(columns)))
    return text(f"EXEC sp_executesql {_literal(sql)}, {_literal(declared)}, {bound}")


def _literal(sql: str) -> str:
    return "N'" + sql.replace("'", "''") + "'"


def _parameter_type(column) -> str:
    """The type of the parameter with the values of ``column``.

    A value longer than its parameter is cut with no error. So a text or binary parameter
    has no length, and the column still refuses what does not fit. ``VARCHAR`` is not
    ``NVARCHAR``: the search by a key of the other type reads the whole table.
    """
    from sqlalchemy import types
    from sqlalchemy.dialects import mssql

    kind = column.type
    if isinstance(kind, types.NullType):  # SQLAlchemy does not know it: a GEOGRAPHY...
        return "NVARCHAR(MAX)"
    name = kind.compile(dialect=mssql.dialect())
    if isinstance(kind, (types.LargeBinary, types.BINARY, types.VARBINARY)):
        return "VARBINARY(MAX)"
    if isinstance(kind, types.String):
        return "NVARCHAR(MAX)" if name.startswith("N") else "VARCHAR(MAX)"
    return name


def upsert_parameters(columns: list[str], rows: list[dict]) -> list[dict]:
    """The ``rows`` as the parameters of ``upsert_statement``.

    pymssql writes ``bytes`` as a text, which a binary column refuses, and a
    ``bytearray`` as a binary literal.
    """
    return [
        {
            f"p{index}": bytearray(row[column])
            if isinstance(row[column], bytes)
            else row[column]
            for index, column in enumerate(columns)
        }
        for row in rows
    ]
