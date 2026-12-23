"""The DuckDB types of the ISO SQL column types."""

from debussy.core.contracts import types
from debussy.provider.cloud.nocloud.duckdb.connection import quote

#: ISO type name -> DuckDB type. ``DECIMAL`` and ``ROW`` are built by
#: ``column_type``. DuckDB checks no length, and has no ``GEOGRAPHY``: its text (WKT) is
#: kept.
_TYPES = {
    "CHAR": "VARCHAR",
    "VARCHAR": "VARCHAR",
    "BINARY": "BLOB",
    "VARBINARY": "BLOB",
    "SMALLINT": "SMALLINT",
    "INTEGER": "INTEGER",
    "BIGINT": "BIGINT",
    "REAL": "DOUBLE",
    "DOUBLE PRECISION": "DOUBLE",
    "BOOLEAN": "BOOLEAN",
    "DATE": "DATE",
    "TIME": "TIME",
    "TIMESTAMP": "TIMESTAMP",
    "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
    "INTERVAL": "INTERVAL",
    "JSON": "JSON",
    "GEOGRAPHY": "VARCHAR",
}
#: The most digits of a DuckDB ``DECIMAL``.
MAX_PRECISION = 38


def column_type(field: dict) -> str:
    """The DuckDB type of an ISO column.

    Raises ``ValueError`` when DuckDB has none that holds its values exactly.
    """
    kind = types.parse(field["type"])
    if kind.name == types.ROW:
        members = ", ".join(
            f"{quote(member['name'])} {column_type(member)}"
            for member in field.get("fields") or []
        )
        duck_type = f"STRUCT({members})"
    elif kind.name == "DECIMAL":
        if kind.precision > MAX_PRECISION:
            raise types.unsupported(
                field, types.too_precise(kind, "DuckDB", MAX_PRECISION)
            )
        duck_type = str(kind)
    elif kind.name in _TYPES:
        # Not TIMESTAMP_NS, which ends in 2262: 9999-12-31 is a common "no end".
        types.fit_seconds(field, kind, types.MICROSECONDS, "DuckDB")
        duck_type = _TYPES[kind.name]
    else:
        raise types.unsupported(field, f"DuckDB has no type for {kind}")
    if (field.get("mode") or "").upper() == types.REPEATED:
        duck_type += "[]"
    return duck_type
