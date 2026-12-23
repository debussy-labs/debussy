"""The column types of Actian and the ISO SQL ones, both ways.

They are the same for its database and its warehouse.

Actian has no nested or repeated columns, no JSON and no spatial type: JSON and
``GEOGRAPHY`` (its text, WKT) are kept as text. See
https://docs.actian.com/vector/7.0/SQLLang/Data_Types.htm. Text and bytes without a
length get one, since Vector tables have no ``LONG VARCHAR``: a ``LONG VARCHAR`` read from
Ingres is a ``VARCHAR`` in ISO, and a ``VARCHAR(4000)`` when it is written back.
"""

from debussy.core.contracts import types

#: The length of text and binary columns without one: Actian's types need it.
STRING_LENGTH = 4000
#: The most bytes of a ``VARCHAR`` or a ``VARBYTE``.
MAX_LENGTH = 32000
#: The most digits of a ``DECIMAL``.
MAX_PRECISION = 38

#: ISO type name -> Actian type, for the types without parameters.
_TYPES = {
    "SMALLINT": "SMALLINT",
    "INTEGER": "INTEGER",
    "BIGINT": "BIGINT",
    "REAL": "FLOAT8",
    "DOUBLE PRECISION": "FLOAT8",
    "BOOLEAN": "BOOLEAN",
    "DATE": "ANSIDATE",
    "JSON": f"VARCHAR({STRING_LENGTH})",
    "GEOGRAPHY": f"VARCHAR({STRING_LENGTH})",
}
_STRINGS = {
    "CHAR": "VARCHAR",
    "VARCHAR": "VARCHAR",
    "BINARY": "VARBYTE",
    "VARBINARY": "VARBYTE",
}
_TIMES = ("TIME", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE")

#: Actian type -> ISO type.
ISO_TYPES = {
    "tinyint": "SMALLINT",
    "integer1": "SMALLINT",
    "smallint": "SMALLINT",
    "integer2": "SMALLINT",
    "integer4": "INTEGER",
    "bigint": "BIGINT",
    "integer8": "BIGINT",
    "float4": "REAL",
    "float8": "DOUBLE PRECISION",
    "decimal": "DECIMAL",
    "money": "DECIMAL(14, 2)",
    "boolean": "BOOLEAN",
    "c": "CHAR",
    "char": "CHAR",
    "nchar": "CHAR",
    "varchar": "VARCHAR",
    "text": "VARCHAR",
    "nvarchar": "VARCHAR",
    "long varchar": "VARCHAR",
    "long nvarchar": "VARCHAR",
    "byte": "BINARY",
    "binary": "BINARY",
    "varbyte": "VARBINARY",
    "byte varying": "VARBINARY",
    "varbinary": "VARBINARY",
    "long byte": "VARBINARY",
    "ansidate": "DATE",
    "time": "TIME",
    "time without time zone": "TIME",
    "timestamp": "TIMESTAMP",
    "timestamp without time zone": "TIMESTAMP",
    "timestamp with time zone": "TIMESTAMP WITH TIME ZONE",
    "timestamp with local time zone": "TIMESTAMP WITH TIME ZONE",
    "interval year to month": "INTERVAL YEAR TO MONTH",
    "interval day to second": "INTERVAL DAY TO SECOND",
    "uuid": "CHAR(36)",
    "ipv4": "VARCHAR(15)",
    "ipv6": "VARCHAR(45)",
}
#: The catalog's name of the numbers of several sizes -> bytes -> Actian type.
SIZED_TYPES = {
    "integer": {1: "integer1", 2: "integer2", None: "integer4", 8: "integer8"},
    "float": {4: "float4", None: "float8"},
}
_INGRESDATE = "an INGRESDATE holds dates, dates with a time and intervals"
#: Actian types that hold values no single ISO type does -> the reason.
UNDECIDABLE = {
    "ingresdate": _INGRESDATE,
    "date": f"DATE is an ANSIDATE or an INGRESDATE, as the server is set; {_INGRESDATE}",
}


def column_type(column: dict) -> str:
    """The Actian type of an ISO ``column``.

    Raises ``ValueError`` when Actian has none that holds its values exactly.
    """
    kind = types.parse(column["type"])
    repeated = (column.get("mode") or "").upper() == types.REPEATED
    if kind.name == types.ROW or repeated:
        raise types.unsupported(column, "Actian has no nested or repeated columns")
    if kind.name in _STRINGS:
        length = kind.length or STRING_LENGTH
        if length > MAX_LENGTH:
            raise types.unsupported(
                column,
                f"Actian has no type for {kind}: the longest is {MAX_LENGTH} bytes",
            )
        return f"{_STRINGS[kind.name]}({length})"
    if kind.name == "DECIMAL":
        if (kind.precision or 0) > MAX_PRECISION:
            raise types.unsupported(
                column, types.too_precise(kind, "Actian", MAX_PRECISION)
            )
        return str(kind)
    if kind.name == "TIME":
        # Without the digits, Actian keeps none of a TIME, and six of a TIMESTAMP.
        return f"TIME({kind.precision})"
    if kind.name in _TIMES:
        return str(kind)
    if kind.name == "INTERVAL" and kind.qualifier:
        months = kind.qualifier.startswith(("YEAR", "MONTH"))
        return f"INTERVAL {'YEAR TO MONTH' if months else 'DAY TO SECOND'}"
    if kind.name in _TYPES:
        return _TYPES[kind.name]
    raise types.unsupported(column, f"Actian has no type for {kind}")


def iso_type(column: types.NativeColumn) -> str:
    """The ISO type of an Actian ``column``.

    Its ``type`` is the name in ``iicolumns``, with the ``length`` there, which is the
    size in bytes of an ``INTEGER`` or a ``FLOAT``. Raises ``ValueError`` when no ISO type
    holds its values.
    """
    name = column.type.lower()
    sizes = SIZED_TYPES.get(name)
    if sizes:
        name = sizes.get(column.length, sizes[None])
    return types.iso_spelling(column, ISO_TYPES.get(name), UNDECIDABLE.get(name))
