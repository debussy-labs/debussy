"""The column types of SQL Server and the ISO SQL ones, both ways.

See https://learn.microsoft.com/sql/t-sql/data-types/data-types-transact-sql. Text is
``NVARCHAR``, which holds any character whatever the collation.
"""

from debussy.core.contracts import types
from debussy.provider.database import scalar_type

#: The most characters of an ``NCHAR`` or an ``NVARCHAR(n)``.
MAX_CHARACTERS = 4000
#: The most bytes of a ``BINARY`` or a ``VARBINARY(n)``.
MAX_BYTES = 8000
#: The most digits of a ``DECIMAL``.
MAX_PRECISION = 38

#: ISO type name -> SQL Server type, for the types without parameters.
_TYPES = {
    "SMALLINT": "SMALLINT",
    "INTEGER": "INT",
    "BIGINT": "BIGINT",
    "REAL": "REAL",
    "DOUBLE PRECISION": "FLOAT",
    "BOOLEAN": "BIT",
    "DATE": "DATE",
    "JSON": "NVARCHAR(MAX)",
}
#: ISO type name -> SQL Server type with a length, and the longest one.
_STRINGS = {
    "CHAR": ("NCHAR", MAX_CHARACTERS),
    "VARCHAR": ("NVARCHAR", MAX_CHARACTERS),
    "BINARY": ("BINARY", MAX_BYTES),
    "VARBINARY": ("VARBINARY", MAX_BYTES),
}
#: ISO type name -> SQL Server type, with the digits of the fractional seconds.
_TIMES = {
    "TIME": "TIME",
    "TIMESTAMP": "DATETIME2",
    "TIMESTAMP WITH TIME ZONE": "DATETIMEOFFSET",
}

#: SQL Server type -> ISO type. ``time``, ``datetime2`` and ``datetimeoffset`` have a
#: seventh digit of fractional seconds, which no ISO type of Debussy has (they stop at
#: microseconds, as the engines do): it is the one part of a value a type here drops.
ISO_TYPES = {
    "bit": "BOOLEAN",
    # From 0 to 255.
    "tinyint": "SMALLINT",
    "smallint": "SMALLINT",
    "int": "INTEGER",
    "bigint": "BIGINT",
    "decimal": "DECIMAL",
    "numeric": "DECIMAL",
    "money": "DECIMAL(19, 4)",
    "smallmoney": "DECIMAL(10, 4)",
    "real": "REAL",
    "float": "DOUBLE PRECISION",
    "char": "CHAR",
    "nchar": "CHAR",
    "varchar": "VARCHAR",
    "nvarchar": "VARCHAR",
    "sysname": "VARCHAR(128)",
    "text": "VARCHAR",
    "ntext": "VARCHAR",
    "xml": "VARCHAR",
    "json": "JSON",
    "uniqueidentifier": "CHAR(36)",
    "binary": "BINARY",
    "varbinary": "VARBINARY",
    "image": "VARBINARY",
    # A row version, not a time.
    "timestamp": "BINARY(8)",
    "rowversion": "BINARY(8)",
    "date": "DATE",
    "time": "TIME",
    "smalldatetime": "TIMESTAMP(0)",
    # Rounded to .000, .003 or .007 seconds.
    "datetime": "TIMESTAMP(3)",
    "datetime2": "TIMESTAMP",
    "datetimeoffset": "TIMESTAMP WITH TIME ZONE",
}
#: SQL Server types that hold values no single ISO type does -> the reason.
UNDECIDABLE = {"sql_variant": "each value has a type of its own"}


def column_type(column: dict) -> str:
    """The SQL Server type of an ISO ``column``.

    Raises ``ValueError`` when SQL Server has none that holds its values exactly.
    """
    kind = scalar_type(column, "SQL Server")
    if kind.name in _STRINGS:
        native, longest = _STRINGS[kind.name]
        if kind.length is not None and kind.length <= longest:
            return f"{native}({kind.length})"
        text = kind.name in ("CHAR", "VARCHAR")
        return "NVARCHAR(MAX)" if text else "VARBINARY(MAX)"
    if kind.name == "DECIMAL":
        if (kind.precision or 0) > MAX_PRECISION:
            raise types.unsupported(
                column, types.too_precise(kind, "SQL Server", MAX_PRECISION)
            )
        return str(kind)
    if kind.name in _TIMES:
        # Without the digits, SQL Server takes seven.
        return f"{_TIMES[kind.name]}({kind.precision})"
    if kind.name in _TYPES:
        return _TYPES[kind.name]
    raise types.unsupported(column, f"SQL Server has no type for {kind}")


def iso_type(column: types.NativeColumn) -> str:
    """The ISO type of a SQL Server ``column``.

    Its ``type`` is the name in ``INFORMATION_SCHEMA.COLUMNS``, with its ``length`` there
    (characters, or -1 for ``MAX``). Raises ``ValueError`` when no ISO type holds its
    values.
    """
    name = column.type.lower()
    return types.iso_spelling(column, ISO_TYPES.get(name), UNDECIDABLE.get(name))
