"""What MySQL says of the columns of a query."""

from debussy.core.contracts.types import NativeColumn

#: The type codes of the protocol -> the type in ``information_schema``, for a column that
#: comes from no table. See
#: https://dev.mysql.com/doc/dev/mysql-server/latest/field__types_8h.html
_TYPES = {
    0: "decimal",
    1: "tinyint",
    2: "smallint",
    3: "int",
    4: "float",
    5: "double",
    7: "timestamp",
    8: "bigint",
    9: "mediumint",
    10: "date",
    11: "time",
    12: "datetime",
    13: "year",
    15: "varchar",
    16: "bit",
    245: "json",
    246: "decimal",
    249: "text",
    250: "text",
    251: "text",
    252: "text",
    253: "varchar",
    254: "char",
    255: "geometry",
}
_BINARY = {"varchar": "varbinary", "char": "binary", "text": "blob"}
#: The character set of a column of bytes.
_BINARY_CHARSET = 63
_NOT_NULL, _UNSIGNED = 1, 32
#: The types whose length is the most the server stores, not one the column declares.
_UNBOUNDED = ("text", "blob")

_COLUMNS = """
SELECT table_schema, table_name, column_name, data_type, column_type,
  character_maximum_length, numeric_precision, numeric_scale, datetime_precision,
  column_comment
FROM information_schema.columns
WHERE table_schema = :schema AND table_name = :table
"""
_CHARACTER_BYTES = """
SELECT maxlen FROM information_schema.character_sets
WHERE character_set_name = @@character_set_results
"""


def describe(connection, query: str) -> list[NativeColumn]:
    """The columns of ``query``, which reads no rows, on a SQLAlchemy ``connection``."""
    from sqlalchemy import text

    cursor = connection.execute(text(f"SELECT * FROM ({query}\n) AS q LIMIT 0")).cursor
    fields = getattr(getattr(cursor, "_result", None), "fields", None)
    if fields is None:
        raise ValueError("The columns of a MySQL query are read with PyMySQL only")
    bytes_ = connection.execute(text(_CHARACTER_BYTES)).scalar() or 1
    sources = {(_text(field.db), field.org_table) for field in fields}
    catalog = {}
    for schema, table in sorted(sources):
        if schema and table:
            for row in connection.execute(
                text(_COLUMNS), {"schema": schema, "table": table}
            ):
                catalog[tuple(row[:3])] = row[3:]
    columns = []
    for field in fields:
        found = catalog.get((_text(field.db), field.org_table, field.org_name))
        nullable = not field.flags & _NOT_NULL
        if found:
            columns.append(_from_catalog(field.name, nullable, *found))
        else:
            columns.append(_from_result(field, nullable, bytes_))
    return columns


def _text(value) -> str:
    return value.decode() if isinstance(value, bytes) else value


def _from_catalog(
    name, nullable, kind, full, length, precision, scale, seconds, comment
) -> NativeColumn:
    kind = _text(kind).lower()
    unsigned = " unsigned" if "unsigned" in _text(full).lower().split() else ""
    return NativeColumn(
        name=name,
        type=kind + unsigned,
        length=None if kind.endswith(_UNBOUNDED) else length,
        precision=precision,
        scale=scale,
        seconds=seconds,
        nullable=nullable,
        comment=_text(comment) or None,
    )


def _from_result(field, nullable: bool, character_bytes: int) -> NativeColumn:
    kind = _TYPES.get(field.type_code, f"type {field.type_code}")
    length = precision = scale = seconds = None
    if kind in _BINARY:
        binary = field.charsetnr == _BINARY_CHARSET
        if kind not in _UNBOUNDED:
            length = field.length if binary else field.length // character_bytes
        kind = _BINARY[kind] if binary else kind
    elif kind == "decimal":
        # The length counts the sign and the decimal point.
        signed = not field.flags & _UNSIGNED
        precision, scale = field.length - signed - bool(field.scale), field.scale
    elif kind == "bit":
        precision = field.length
    elif kind in ("time", "datetime", "timestamp"):
        seconds = field.scale
    elif field.flags & _UNSIGNED:
        kind += " unsigned"
    return NativeColumn(
        name=field.name,
        type=kind,
        length=length,
        precision=precision,
        scale=scale,
        seconds=seconds,
        nullable=nullable,
    )
