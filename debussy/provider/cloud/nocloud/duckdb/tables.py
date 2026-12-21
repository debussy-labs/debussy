"""The ``warehouse.create_table`` and ``warehouse.update_table`` actions on DuckDB.

Tables keep their columns and time partitioning (in ``METADATA_TABLE``), and external
tables are views over Parquet files.
"""

import logging

from debussy.core.contracts import types
from debussy.core.contracts.actions import warehouse as actions
from debussy.provider.cloud.nocloud.duckdb.connection import (
    METADATA_TABLE,
    attached_catalog,
    connect,
    literal,
    local_path,
    quote,
    split,
    table_name,
    without_none,
)

log = logging.getLogger(__name__)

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
        duck_type = _TYPES[kind.name]
    else:
        raise types.unsupported(field, f"DuckDB has no type for {kind}")
    if (field.get("mode") or "").upper() == types.REPEATED:
        duck_type += "[]"
    return duck_type


def table_columns(connection, dataset_id: str, table_id: str) -> list[str]:
    rows = connection.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ? "
        "ORDER BY ordinal_position",
        [attached_catalog(), dataset_id, table_id],
    ).fetchall()
    return [row[0] for row in rows]


def save_partitioning(connection, dataset_id, table_id, partitioning) -> None:
    if not partitioning:
        return
    kind = partitioning.get("type", "DAY").upper()
    if kind not in actions.PARTITION_TYPES:
        raise ValueError(f"Unsupported partitioning type {kind}")
    connection.execute(
        f"INSERT OR REPLACE INTO {METADATA_TABLE} VALUES (?, ?, ?, ?)",
        [dataset_id, table_id, kind, partitioning.get("field")],
    )


def create_if_missing(connection, dataset_id, table_id, columns, partitioning) -> bool:
    """Create the table if it does not exist. Returns whether it did."""
    if table_columns(connection, dataset_id, table_id):
        return False
    if not columns:
        raise ValueError(f"Table {dataset_id}.{table_id} needs columns")
    definition = ", ".join(f"{quote(c['name'])} {column_type(c)}" for c in columns)
    connection.execute(
        f"CREATE SCHEMA IF NOT EXISTS {quote(attached_catalog())}.{quote(dataset_id)}"
    )
    connection.execute(
        f"CREATE TABLE {table_name(dataset_id, table_id)} ({definition})"
    )
    save_partitioning(connection, dataset_id, table_id, partitioning)
    return True


def create_external(connection, dataset_id, table_id, external) -> bool:
    """An external table: a view over the Parquet files under its prefix."""
    if table_columns(connection, dataset_id, table_id):
        return False
    source_format = external.get("format", "PARQUET").upper()
    if source_format != "PARQUET":
        raise NotImplementedError("DuckDB external tables read PARQUET files only")
    prefix = local_path(external["source_uri_prefix"]).rstrip("/")
    hive = str(bool(external.get("hive_partitioning", True))).lower()
    connection.execute(
        f"CREATE SCHEMA IF NOT EXISTS {quote(attached_catalog())}.{quote(dataset_id)}"
    )
    connection.execute(
        f"CREATE VIEW {table_name(dataset_id, table_id)} AS SELECT * FROM "
        f"read_parquet({literal(prefix + '/**/*.parquet')}, "
        f"hive_partitioning = {hive}, union_by_name = true)"
    )
    return True


def create_table(
    table: str,
    columns: list | None = None,
    partitioning: dict | None = None,
    external: dict | None = None,
    if_exists: str = "log",
    type_system: str | None = None,
    **_,
) -> str:
    """Create a table, or an external table (a view over Parquet files).

    An existing table is kept, or is an error with ``if_exists="fail"``. Returns
    ``<dataset>.<table>``.
    """
    dataset_id, table_id = split(table)
    columns = without_none(types.iso_columns(columns, type_system) or [])
    with connect() as connection:
        if external:
            created = create_external(connection, dataset_id, table_id, external)
        else:
            created = create_if_missing(
                connection, dataset_id, table_id, columns, partitioning
            )
    if created:
        log.info("Created table %s.%s in the DuckDB warehouse", dataset_id, table_id)
    elif if_exists == "fail":
        raise ValueError(f"Table {dataset_id}.{table_id} already exists")
    return f"{dataset_id}.{table_id}"


def update_table(
    table: str,
    columns: list | None = None,
    partitioning: dict | None = None,
    type_system: str | None = None,
    **_,
) -> str:
    """Add the new columns and keep the partitioning.

    Descriptions and policy tags have no DuckDB equivalent. Returns
    ``<dataset>.<table>``.
    """
    dataset_id, table_id = split(table)
    columns = without_none(types.iso_columns(columns, type_system) or [])
    with connect() as connection:
        existing = set(table_columns(connection, dataset_id, table_id))
        if not existing:
            raise ValueError(f"Table {dataset_id}.{table_id} does not exist")
        for column in columns:
            if column["name"] not in existing:
                connection.execute(
                    f"ALTER TABLE {table_name(dataset_id, table_id)} ADD COLUMN "
                    f"{quote(column['name'])} {column_type(column)}"
                )
        save_partitioning(connection, dataset_id, table_id, partitioning)
    return f"{dataset_id}.{table_id}"
