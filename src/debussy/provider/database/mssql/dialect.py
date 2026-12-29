"""The entry of SQL Server in the database registry (``debussy.routing.rdbms``)."""

from debussy.provider.database import quote, split_key, tables
from debussy.provider.database.mssql.catalog import describe
from debussy.provider.database.mssql.times import exact_times
from debussy.provider.database.mssql.types import column_type, iso_type

__all__ = ["column_type", "describe", "exact_times", "iso_type", "quote", "tables"]

ALIASES = ("sqlserver",)
#: pymssql (``debussy[mssql]``), which needs no ODBC driver.
DRIVER = "mssql+pymssql"
JDBC = (
    "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    "jdbc:sqlserver://{host}:{jdbc_port|port};databaseName={database}{jdbc_options|}",
)
JDBC_ARTIFACT = "com.microsoft.sqlserver:mssql-jdbc"
#: SQL Server has no read-only session: grant the user only ``SELECT``.
READ_ONLY_SESSION = None
#: A ``DATETIME`` reads a plain text as the login's language orders the day and the month.
TIMESTAMP_LITERAL = "CAST('{value}' AS DATETIME2)"


def upsert_statement(table, columns: list[str], source=None):
    """A ``MERGE`` into ``table`` by its primary key.

    Without a ``source`` table it has one bound parameter per column, ``p0``, ``p1``...
    in the order of ``columns`` (``upsert_parameters`` builds them). SQLAlchemy has no
    MERGE construct, so the statement is text with quoted identifiers.
    """
    from sqlalchemy import text
    from sqlalchemy.dialects import mssql

    quote = mssql.dialect().identifier_preparer
    keys, updated = split_key(table, columns)
    names = ", ".join(quote.quote(column) for column in columns)
    if source is None:
        values = ", ".join(f":p{index}" for index in range(len(columns)))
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
    return text(sql)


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
