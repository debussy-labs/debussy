"""The Actian types of the ISO SQL column types.

Actian has no nested or repeated columns, no JSON and no spatial type: JSON and
``GEOGRAPHY`` (its text, WKT) are kept as text. See
https://docs.actian.com/vector/7.0/SQLLang/Data_Types.htm.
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


def column_type(column: dict) -> str:
    """The Actian type of an ISO ``column``.

    Raises ``ValueError`` when Actian has none that holds its values exactly.
    """
    kind = types.parse(column["type"])
    repeated = (column.get("mode") or "").upper() == types.REPEATED
    if kind.name == types.ROW or repeated:
        raise types.unsupported(
            column, "the Actian warehouse has no nested or repeated columns"
        )
    if kind.name in _STRINGS:
        length = kind.length or STRING_LENGTH
        if length > MAX_LENGTH:
            raise types.unsupported(
                column,
                f"the Actian warehouse has no type for {kind}: the longest is "
                f"{MAX_LENGTH} bytes",
            )
        return f"{_STRINGS[kind.name]}({length})"
    if kind.name == "DECIMAL":
        if kind.precision > MAX_PRECISION:
            raise types.unsupported(
                column, types.too_precise(kind, "Actian", MAX_PRECISION)
            )
        return str(kind)
    if kind.name in _TIMES:
        return str(kind)
    if kind.name == "INTERVAL" and kind.qualifier:
        months = kind.qualifier.startswith(("YEAR", "MONTH"))
        return f"INTERVAL {'YEAR TO MONTH' if months else 'DAY TO SECOND'}"
    if kind.name in _TYPES:
        return _TYPES[kind.name]
    raise types.unsupported(column, f"the Actian warehouse has no type for {kind}")
