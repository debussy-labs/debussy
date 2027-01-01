"""The column types of BigQuery and the ISO SQL ones, both ways.

``ISO_TYPES`` reads the BigQuery names of a table definition with ``type_system:
bigquery`` (``debussy.core.contracts.types``); ``field`` maps an ISO column to a field
of a REST table schema.
"""

from debussy.core.contracts import types
from debussy.core.contracts.actions.warehouse import fit_description

#: BigQuery TableFieldSchema.description, including nested fields.
COLUMN_DESCRIPTION_LIMIT = 1024

#: BigQuery type name -> the ISO type with its meaning.
ISO_TYPES = {
    "STRING": "VARCHAR",
    "BYTES": "VARBINARY",
    "INT64": "BIGINT",
    "INTEGER": "BIGINT",
    "FLOAT64": "DOUBLE PRECISION",
    "FLOAT": "DOUBLE PRECISION",
    "NUMERIC": "NUMERIC(38, 9)",
    "BIGNUMERIC": "NUMERIC(76, 38)",
    "BOOL": "BOOLEAN",
    "BOOLEAN": "BOOLEAN",
    "DATE": "DATE",
    "TIME": "TIME",
    "DATETIME": "TIMESTAMP",
    "TIMESTAMP": "TIMESTAMP WITH TIME ZONE",
    "INTERVAL": "INTERVAL",
    "JSON": "JSON",
    "RECORD": "ROW",
    "STRUCT": "ROW",
}

#: ISO type name -> BigQuery type name, except ``DECIMAL`` (``_decimal``).
_TYPES = {
    "CHAR": "STRING",
    "VARCHAR": "STRING",
    "BINARY": "BYTES",
    "VARBINARY": "BYTES",
    "SMALLINT": "INT64",
    "INTEGER": "INT64",
    "BIGINT": "INT64",
    "REAL": "FLOAT64",
    "DOUBLE PRECISION": "FLOAT64",
    "BOOLEAN": "BOOL",
    "DATE": "DATE",
    "TIME": "TIME",
    "TIMESTAMP": "DATETIME",
    "TIMESTAMP WITH TIME ZONE": "TIMESTAMP",
    "INTERVAL": "INTERVAL",
    "JSON": "JSON",
    "ROW": "RECORD",
    "GEOGRAPHY": "GEOGRAPHY",
}

#: BigQuery type -> its largest scale and number of integer digits.
_DECIMALS = {"NUMERIC": (9, 29), "BIGNUMERIC": (38, 38)}
#: BigQuery type -> its precision and scale when the column gives none.
_WHOLE = {"NUMERIC": (38, 9), "BIGNUMERIC": (76, 38)}


def _decimal(column: dict, kind: types.ColumnType) -> dict:
    """The smallest decimal type that holds ``kind``, with its parameters."""
    precision, scale = kind.precision, kind.scale
    for name, (most_scale, most_integer) in _DECIMALS.items():
        if (precision, scale) == _WHOLE[name]:
            return {"type": name}
        if scale <= most_scale and precision - scale <= most_integer:
            return {"type": name, "precision": str(precision), "scale": str(scale)}
    raise types.unsupported(
        column,
        f"BigQuery has no type for {kind}: BIGNUMERIC holds 38 digits on each side of "
        "the decimal point",
    )


def iso_type(schema_field: dict) -> str:
    """The ISO type of a field of a REST table schema."""
    name = schema_field["type"].upper()
    if name in ("RECORD", "STRUCT"):
        fields = ", ".join(
            f"{inner['name']} {iso_type(inner)}" for inner in schema_field["fields"]
        )
        kind = f"ROW({fields})"
    elif name in _DECIMALS and schema_field.get("precision"):
        kind = f"DECIMAL({schema_field['precision']}, {schema_field.get('scale') or 0})"
    else:
        # A type with no ISO one, such as GEOGRAPHY, keeps its name.
        kind = ISO_TYPES.get(name, name)
    return f"{kind} ARRAY" if schema_field.get("mode") == "REPEATED" else kind


def field(column: dict) -> dict:
    """The REST table schema field of an ISO ``column``."""
    kind = types.parse(column["type"])
    if kind.name == "DECIMAL":
        mapped = _decimal(column, kind)
    elif kind.name in _TYPES:
        types.fit_seconds(column, kind, types.MICROSECONDS, "BigQuery")
        mapped = {"type": _TYPES[kind.name]}
        if kind.length is not None:
            mapped["maxLength"] = str(kind.length)
    else:
        raise types.unsupported(column, f"BigQuery has no type for {kind}")
    result = {**column, **mapped}
    if column.get("description") is not None:
        text = fit_description(column["description"], COLUMN_DESCRIPTION_LIMIT)
        if text is None:
            del result["description"]
        else:
            result["description"] = text
    if column.get("fields"):
        result["fields"] = [field(inner) for inner in column["fields"]]
    return result
