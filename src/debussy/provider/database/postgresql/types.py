"""The column types of PostgreSQL and the ISO SQL ones, both ways.

See https://www.postgresql.org/docs/current/datatype.html.
"""

from dataclasses import replace

from debussy.core.contracts import types

#: The most characters of a ``CHAR`` or a ``VARCHAR``.
MAX_LENGTH = 10485760
#: The most digits a ``NUMERIC`` declares.
MAX_PRECISION = 1000

#: ISO type name -> PostgreSQL type, for the types whose name differs.
_TYPES = {
    "BINARY": "BYTEA",
    "VARBINARY": "BYTEA",
    # Of any fields: the ISO qualifiers have parameters PostgreSQL does not.
    "INTERVAL": "INTERVAL",
}
#: ISO types PostgreSQL spells the same way, parameters included.
_SAME = (
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "DECIMAL",
    "REAL",
    "DOUBLE PRECISION",
    "BOOLEAN",
    "DATE",
    "TIME",
    "TIMESTAMP",
    "TIMESTAMP WITH TIME ZONE",
    # Not JSONB, which drops repeated keys and refuses some characters.
    "JSON",
)

#: PostgreSQL type, by its name in ``format_type`` and in ``pg_type`` -> ISO type.
ISO_TYPES = {
    "smallint": "SMALLINT",
    "int2": "SMALLINT",
    "integer": "INTEGER",
    "int4": "INTEGER",
    "bigint": "BIGINT",
    "int8": "BIGINT",
    "oid": "BIGINT",
    "numeric": "DECIMAL",
    "real": "REAL",
    "float4": "REAL",
    "double precision": "DOUBLE PRECISION",
    "float8": "DOUBLE PRECISION",
    "boolean": "BOOLEAN",
    "bool": "BOOLEAN",
    "character": "CHAR",
    "bpchar": "CHAR",
    "character varying": "VARCHAR",
    "varchar": "VARCHAR",
    "text": "VARCHAR",
    "citext": "VARCHAR",
    "name": "VARCHAR",
    "xml": "VARCHAR",
    "inet": "VARCHAR",
    "cidr": "VARCHAR",
    "macaddr": "VARCHAR",
    "macaddr8": "VARCHAR",
    "uuid": "CHAR(36)",
    # The text of the bits, 0 and 1, as the drivers return them.
    "bit": "CHAR",
    "bit varying": "VARCHAR",
    "varbit": "VARCHAR",
    "bytea": "VARBINARY",
    "date": "DATE",
    "time without time zone": "TIME",
    "time": "TIME",
    "timestamp without time zone": "TIMESTAMP",
    "timestamp": "TIMESTAMP",
    "timestamp with time zone": "TIMESTAMP WITH TIME ZONE",
    "timestamptz": "TIMESTAMP WITH TIME ZONE",
    "interval": "INTERVAL",
    "json": "JSON",
    "jsonb": "JSON",
}
#: PostgreSQL types that hold values no single ISO type does -> the reason.
UNDECIDABLE = {
    "money": "the digits after the decimal point depend on the server's lc_monetary; "
    "declare DECIMAL(19, 2) when it has two",
}


def column_type(column: dict) -> str:
    """The PostgreSQL type of an ISO ``column``.

    Raises ``ValueError`` when PostgreSQL has none that holds its values exactly.
    """
    kind = types.parse(column["type"])
    repeated = (column.get("mode") or "").upper() == types.REPEATED
    if kind.name in ("CHAR", "VARCHAR"):
        short = kind.length is not None and kind.length <= MAX_LENGTH
        native = f"{kind.name}({kind.length})" if short else "TEXT"
    elif kind.name == "DECIMAL" and (kind.precision or 0) > MAX_PRECISION:
        raise types.unsupported(
            column, types.too_precise(kind, "PostgreSQL", MAX_PRECISION)
        )
    elif kind.name in _SAME:
        kind = types.fit_seconds(column, kind, types.MICROSECONDS, "PostgreSQL")
        native = str(replace(kind, array=False))
    elif kind.name in _TYPES:
        native = _TYPES[kind.name]
    else:
        raise types.unsupported(column, f"PostgreSQL has no type for {kind}")
    return f"{native}[]" if repeated or kind.array else native


def iso_type(column: types.NativeColumn) -> str:
    """The ISO type of a PostgreSQL ``column``.

    Its ``type`` is the name without the parameters, such as ``character varying`` or
    ``varchar``; ``[]`` ends the one of an array. Raises ``ValueError`` when no ISO type
    holds its values.
    """
    name = column.type.lower()
    if name.endswith("[]"):
        element = replace(column, type=name.rstrip("[]"))
        return f"{iso_type(element)} ARRAY"
    return types.iso_spelling(column, ISO_TYPES.get(name), UNDECIDABLE.get(name))
