"""What SQL Server says of the columns of a query."""

from debussy.core.contracts.types import NativeColumn
from debussy.provider.database.mssql.times import literal

#: The columns of a query, without running it (SQL Server 2012 and later). The last
#: argument asks for the table each one comes from.
_DESCRIBE = """
SELECT d.name, COALESCE(d.user_type_name, d.system_type_name), d.max_length, d.precision,
  d.scale, d.is_nullable, d.error_message, CAST(p.value AS NVARCHAR(4000))
FROM sys.dm_exec_describe_first_result_set({query}, NULL, 1) AS d
LEFT JOIN sys.columns AS c
  ON c.name = d.source_column AND c.object_id =
    OBJECT_ID(QUOTENAME(d.source_schema) + '.' + QUOTENAME(d.source_table))
LEFT JOIN sys.extended_properties AS p
  ON p.class = 1 AND p.name = 'MS_Description'
    AND p.major_id = c.object_id AND p.minor_id = c.column_id
WHERE COALESCE(d.is_hidden, 0) = 0
ORDER BY d.column_ordinal
"""
#: The types with two bytes per character.
_WIDE = ("nchar", "nvarchar", "sysname")
_WITH_LENGTH = (*_WIDE, "char", "varchar", "binary", "varbinary")


def describe(connection, query: str) -> list[NativeColumn]:
    """The columns of ``query``, which does not run, on a SQLAlchemy ``connection``."""
    rows = connection.exec_driver_sql(_DESCRIBE.format(query=literal(query))).fetchall()
    error = next((row[6] for row in rows if row[6]), None)
    if error or not rows:
        raise ValueError(error or "SQL Server did not describe the query")
    return [_column(*row[:6], row[7]) for row in rows]


def _column(name, full_type, size, precision, scale, nullable, comment) -> NativeColumn:
    if full_type is None:
        raise ValueError(f"SQL Server did not describe the column {name}")
    kind = full_type.split("(")[0]
    length = None
    if kind in _WITH_LENGTH:
        length = size // 2 if kind in _WIDE and size > 0 else size
    return NativeColumn(
        name=name or "",
        type=kind,
        length=length,
        precision=precision,
        scale=scale,
        seconds=scale,
        nullable=bool(nullable),
        comment=comment or None,
    )
