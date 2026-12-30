"""The column types of SQLite and the ISO SQL ones, both ways.

SQLite stores integers of 64 bits, floating point numbers, text and bytes, and does not
enforce the type a column declares, nor its length (https://sqlite.org/datatype3.html).
So a declared type becomes the ISO type of what the column can hold: ``INT`` is a
``BIGINT``, and ``VARCHAR(20)`` a ``VARCHAR``.
"""

from debussy.core.contracts import types
from debussy.provider.database import scalar_type

#: The digits a floating point number, how SQLite stores a ``DECIMAL``, keeps exactly.
MAX_PRECISION = 15

#: ISO type name -> SQLite type, except ``DECIMAL``.
_TYPES = {
    "CHAR": "TEXT",
    "VARCHAR": "TEXT",
    "BINARY": "BLOB",
    "VARBINARY": "BLOB",
    "SMALLINT": "INTEGER",
    "INTEGER": "INTEGER",
    "BIGINT": "INTEGER",
    "REAL": "REAL",
    "DOUBLE PRECISION": "REAL",
    "BOOLEAN": "BOOLEAN",
    "DATE": "DATE",
    "TIME": "TIME",
    "TIMESTAMP": "TIMESTAMP",
    # In UTC: SQLAlchemy takes a type with the longer name for a number, which no time is.
    "TIMESTAMP WITH TIME ZONE": "TIMESTAMP",
    "JSON": "JSON",
}

#: The type a SQLite column declares -> ISO type.
ISO_TYPES = {
    "int": "BIGINT",
    "integer": "BIGINT",
    "tinyint": "BIGINT",
    "smallint": "BIGINT",
    "mediumint": "BIGINT",
    "bigint": "BIGINT",
    "real": "DOUBLE PRECISION",
    "float": "DOUBLE PRECISION",
    "double": "DOUBLE PRECISION",
    "double precision": "DOUBLE PRECISION",
    "decimal": "DECIMAL",
    "numeric": "DECIMAL",
    "text": "VARCHAR",
    "clob": "VARCHAR",
    "char": "VARCHAR",
    "character": "VARCHAR",
    "nchar": "VARCHAR",
    "varchar": "VARCHAR",
    "nvarchar": "VARCHAR",
    "blob": "VARBINARY",
    "boolean": "BOOLEAN",
    "bool": "BOOLEAN",
    "date": "DATE",
    "time": "TIME",
    "datetime": "TIMESTAMP",
    "timestamp": "TIMESTAMP",
    "timestamp with time zone": "TIMESTAMP WITH TIME ZONE",
    "json": "JSON",
}


def column_type(column: dict) -> str:
    """The SQLite type of an ISO ``column``.

    Raises ``ValueError`` when SQLite has none.
    """
    kind = scalar_type(column, "SQLite")
    if kind.name == "DECIMAL":
        # As text, a number keeps the digits a floating point one loses.
        return str(kind) if (kind.precision or 0) <= MAX_PRECISION else "TEXT"
    if kind.name in _TYPES:
        return _TYPES[kind.name]
    raise types.unsupported(column, f"SQLite has no type for {kind}")


def iso_type(column: types.NativeColumn) -> str:
    """The ISO type of a SQLite ``column``.

    Its ``type`` is the declared one, without the parameters. Raises ``ValueError`` when
    no ISO type holds its values.
    """
    iso = ISO_TYPES.get(column.type.lower())
    if iso in ("VARCHAR", "TIME", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE"):
        return iso
    return types.iso_spelling(column, iso)
