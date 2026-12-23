"""The column types of MySQL and the ISO SQL ones, both ways.

See https://dev.mysql.com/doc/refman/8.4/en/data-types.html. ``TIMESTAMP WITH TIME ZONE``
is MySQL's ``TIMESTAMP``, the only type that keeps an instant; it goes from 1970 to 2038.
"""

from debussy.core.contracts import types
from debussy.provider.database import scalar_type

#: The most characters of a ``CHAR``, and bytes of a ``BINARY``.
MAX_FIXED = 255
#: The most characters of a ``VARCHAR`` in a row of 65,535 bytes, 4 bytes each.
MAX_VARCHAR = 16383
#: The most bytes of a ``VARBINARY`` in the same row.
MAX_VARBINARY = 65532
#: The most digits of a ``DECIMAL``, and the most after the decimal point.
MAX_PRECISION, MAX_SCALE = 65, 30

#: ISO type name -> MySQL type, for the types without parameters.
_TYPES = {
    "SMALLINT": "SMALLINT",
    "INTEGER": "INT",
    "BIGINT": "BIGINT",
    "REAL": "FLOAT",
    "DOUBLE PRECISION": "DOUBLE",
    "BOOLEAN": "BOOLEAN",
    "DATE": "DATE",
    "JSON": "JSON",
}
#: ISO type name -> the MySQL type of any length up to the longest, the longest, and the
#: type of the others.
_STRINGS = {
    "CHAR": ("VARCHAR", MAX_VARCHAR, "LONGTEXT"),
    "VARCHAR": ("VARCHAR", MAX_VARCHAR, "LONGTEXT"),
    "BINARY": ("VARBINARY", MAX_VARBINARY, "LONGBLOB"),
    "VARBINARY": ("VARBINARY", MAX_VARBINARY, "LONGBLOB"),
}
#: ISO type name -> MySQL type, with the digits of the fractional seconds.
_TIMES = {
    "TIME": "TIME",
    "TIMESTAMP": "DATETIME",
    "TIMESTAMP WITH TIME ZONE": "TIMESTAMP",
}

#: MySQL type -> ISO type.
ISO_TYPES = {
    # TINYINT(1), MySQL's BOOLEAN, also holds the other numbers.
    "tinyint": "SMALLINT",
    "smallint": "SMALLINT",
    "mediumint": "INTEGER",
    "int": "INTEGER",
    "bigint": "BIGINT",
    "decimal": "DECIMAL",
    "float": "REAL",
    "double": "DOUBLE PRECISION",
    "year": "SMALLINT",
    "char": "CHAR",
    "varchar": "VARCHAR",
    "tinytext": "VARCHAR",
    "text": "VARCHAR",
    "mediumtext": "VARCHAR",
    "longtext": "VARCHAR",
    "enum": "VARCHAR",
    "set": "VARCHAR",
    "binary": "BINARY",
    "varbinary": "VARBINARY",
    "tinyblob": "VARBINARY",
    "blob": "VARBINARY",
    "mediumblob": "VARBINARY",
    "longblob": "VARBINARY",
    "date": "DATE",
    "time": "TIME",
    "datetime": "TIMESTAMP",
    "timestamp": "TIMESTAMP WITH TIME ZONE",
    "json": "JSON",
}
#: MySQL ``UNSIGNED`` type -> ISO type, which has only signed numbers.
UNSIGNED_ISO_TYPES = {
    "tinyint": "SMALLINT",
    "smallint": "INTEGER",
    "mediumint": "INTEGER",
    "int": "BIGINT",
    "bigint": "DECIMAL(20, 0)",
}


def column_type(column: dict) -> str:
    """The MySQL type of an ISO ``column``.

    Raises ``ValueError`` when MySQL has none that holds its values exactly.
    """
    kind = scalar_type(column, "MySQL")
    if kind.name in _STRINGS:
        varying, longest, unbounded = _STRINGS[kind.name]
        if kind.length is None or kind.length > longest:
            return unbounded
        fixed = kind.name in ("CHAR", "BINARY") and kind.length <= MAX_FIXED
        return str(kind) if fixed else f"{varying}({kind.length})"
    if kind.name == "DECIMAL":
        if (kind.precision or 0) > MAX_PRECISION:
            raise types.unsupported(
                column, types.too_precise(kind, "MySQL", MAX_PRECISION)
            )
        if (kind.scale or 0) > MAX_SCALE:
            raise types.unsupported(
                column,
                f"MySQL has no type for {kind}: its DECIMAL has at most {MAX_SCALE} "
                "digits after the decimal point",
            )
        return str(kind)
    if kind.name in _TIMES:
        kind = types.fit_seconds(column, kind, types.MICROSECONDS, "MySQL")
        # Without the digits, MySQL keeps no fractional seconds.
        return f"{_TIMES[kind.name]}({kind.precision})"
    if kind.name in _TYPES:
        return _TYPES[kind.name]
    raise types.unsupported(column, f"MySQL has no type for {kind}")


def iso_type(column: types.NativeColumn) -> str:
    """The ISO type of a MySQL ``column``.

    Its ``type`` is the catalog's, without the parameters: ``int``, ``int unsigned``.
    Raises ``ValueError`` when no ISO type holds its values.
    """
    name, *attributes = column.type.lower().split()
    if name == "bit":
        # A string of up to 64 bits, which the drivers return as bytes.
        return f"BINARY({((column.precision or 64) + 7) // 8})"
    iso = UNSIGNED_ISO_TYPES.get(name) if "unsigned" in attributes else None
    return types.iso_spelling(column, iso or ISO_TYPES.get(name))
