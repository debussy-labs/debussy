"""What each engine casts a column to, from its ISO SQL type.

One map for every engine that writes the raw vault's files, so the files of a table are
the same whichever engine extracted it. The files must have the width of the table's
columns (a ``SMALLINT`` is 16 bits), because some warehouses read them as such.

A type that is not here (nested, ``JSON``, ``INTERVAL``, a provider's own) is left as
the source returns it, and so is a ``DECIMAL`` of more than 38 digits.
"""

from debussy.core.contracts import types

#: ISO type name -> (Arrow type, Spark SQL type). ``None`` is left as it is. Spark has
#: no time of day: its job knows ``TIME`` by its ISO type.
_CASTS = {
    "CHAR": ("string", "string"),
    "VARCHAR": ("string", "string"),
    "BINARY": ("binary", "binary"),
    "VARBINARY": ("binary", "binary"),
    "SMALLINT": ("int16", "smallint"),
    "INTEGER": ("int32", "int"),
    "BIGINT": ("int64", "bigint"),
    "REAL": ("float64", "double"),
    "DOUBLE PRECISION": ("float64", "double"),
    "BOOLEAN": ("bool", "boolean"),
    "DATE": ("date32", "date"),
    "TIME": ("time64[us]", "TIME"),
    "TIMESTAMP": ("timestamp[us]", "timestamp_ntz"),
    "TIMESTAMP WITH TIME ZONE": ("timestamp[us, UTC]", "timestamp"),
}
#: The most digits of a decimal, in Spark and in the files every warehouse reads.
MAX_PRECISION = 38


def _cast(text: str, engine: int) -> str | None:
    kind = types.parse(text)
    if kind.array:
        return None
    if kind.name == "DECIMAL":
        if kind.precision > MAX_PRECISION:
            return None
        return f"decimal({kind.precision},{kind.scale})"
    if types.is_exact_time(kind):
        # Spark's job reads and writes them as text by their ISO type.
        return ("string", str(kind))[engine]
    return _CASTS.get(kind.name, (None, None))[engine]


def spark_types(column_types: dict[str, str]) -> dict[str, str]:
    """Column name -> Spark SQL type, for the columns Spark casts.

    ``column_types`` are ISO types. A time finer than microseconds keeps its ISO type,
    such as ``TIMESTAMP(7)``: the Spark jobs write it as text. ``TIME`` keeps its
    name too: a driver returns it as text or as a timestamp.
    """
    casts = {name: _cast(text, 1) for name, text in column_types.items()}
    return {name: cast for name, cast in casts.items() if cast}


def arrow_type(text: str):
    """The Arrow type of the ISO type ``text``, or ``None`` to leave it as it is."""
    import pyarrow as pa

    name = _cast(text, 0)
    if name is None:
        return None
    if name.startswith("decimal"):
        kind = types.parse(text)
        return pa.decimal128(kind.precision, kind.scale)
    special = {
        "time64[us]": pa.time64("us"),
        "timestamp[us]": pa.timestamp("us"),
        "timestamp[us, UTC]": pa.timestamp("us", tz="UTC"),
    }
    return special[name] if name in special else pa.type_for_alias(name)
