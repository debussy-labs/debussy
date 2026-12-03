"""A DuckDB file that stands in for BigQuery.

The functions take the parameters of the ``bigquery.*`` actions
(``debussy.provider.gcp.bigquery``): ``create_table`` and ``update_table``
keep the table's columns and time partitioning, and ``insert_job`` runs load
jobs of Parquet files (with Hive partitions, write dispositions and partition
decorators). Query, extract and copy jobs are not supported, since they are
BigQuery SQL.

A BigQuery table ``<project>.<dataset>.<table>`` is the DuckDB table
``<dataset>.<table>``. The file is ``DEBUSSY__NOCLOUD__WAREHOUSE``; source
URIs go through the storage root (``debussy.provider.nocloud.local_uri``).
DuckDB comes with the ``nocloud`` extra: ``pip install "debussy[nocloud]"``.
"""

import glob
import json
import logging
import re
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from debussy.provider.nocloud import (
    STORAGE_ROOT_VARIABLE,
    WAREHOUSE_VARIABLE,
    local_uri,
    warehouse_path,
)

log = logging.getLogger(__name__)

#: Table metadata DuckDB has no place for: the time partitioning.
METADATA_TABLE = "main._debussy_tables"

_TYPES = {
    "STRING": "VARCHAR",
    "BYTES": "BLOB",
    "INTEGER": "BIGINT",
    "INT64": "BIGINT",
    "FLOAT": "DOUBLE",
    "FLOAT64": "DOUBLE",
    "NUMERIC": "DECIMAL(38, 9)",
    "BIGNUMERIC": "DOUBLE",
    "BOOLEAN": "BOOLEAN",
    "BOOL": "BOOLEAN",
    "TIMESTAMP": "TIMESTAMPTZ",
    "DATETIME": "TIMESTAMP",
    "DATE": "DATE",
    "TIME": "TIME",
    "JSON": "VARCHAR",
    "GEOGRAPHY": "VARCHAR",
}
_PARTITION_FORMATS = {
    "YEAR": ("%Y", 4),
    "MONTH": ("%Y%m", 6),
    "DAY": ("%Y%m%d", 8),
    "HOUR": ("%Y%m%d%H", 10),
}


def _without_none(value: Any) -> Any:
    """``value`` without the ``None`` values of its dicts, at any depth."""
    if isinstance(value, dict):
        return {k: _without_none(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_without_none(v) for v in value]
    return value


def _local_path(uri: str) -> str:
    path = local_uri(uri)
    if "://" in path:
        raise ValueError(
            f"{uri} is not local: set {STORAGE_ROOT_VARIABLE} (debussy run "
            "--storage-root) to read Cloud Storage URIs from a directory"
        )
    return path


@contextmanager
def connect() -> Iterator:
    """A connection to the warehouse file, in UTC."""
    try:
        import duckdb
    except ImportError:
        raise ImportError(
            'The DuckDB warehouse needs duckdb: pip install "debussy[nocloud]"'
        ) from None
    path = warehouse_path()
    if path is None:
        raise ValueError(f"{WAREHOUSE_VARIABLE} is not set")
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(path))
    try:
        connection.execute("SET TimeZone = 'UTC'")
        connection.execute(
            f"CREATE TABLE IF NOT EXISTS {METADATA_TABLE} "
            "(dataset VARCHAR, name VARCHAR, partition_type VARCHAR, "
            "partition_field VARCHAR, PRIMARY KEY (dataset, name))"
        )
        yield connection
    finally:
        connection.close()


# ---------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------
def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _table_name(dataset_id: str, table_id: str) -> str:
    return f"{_quote(dataset_id)}.{_quote(table_id)}"


def column_type(field: dict) -> str:
    """The DuckDB type of a BigQuery schema field."""
    kind = field.get("type", "STRING").upper()
    if kind in ("RECORD", "STRUCT"):
        members = ", ".join(
            f"{_quote(member['name'])} {column_type(member)}"
            for member in field.get("fields", [])
        )
        duck_type = f"STRUCT({members})"
    else:
        try:
            duck_type = _TYPES[kind]
        except KeyError:
            raise ValueError(f"Unsupported BigQuery type {kind}") from None
    if (field.get("mode") or "").upper() == "REPEATED":
        duck_type += "[]"
    return duck_type


def _columns(connection, dataset_id: str, table_id: str) -> list[str]:
    rows = connection.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
        [dataset_id, table_id],
    ).fetchall()
    return [row[0] for row in rows]


def _save_partitioning(connection, dataset_id, table_id, resource: dict) -> None:
    partitioning = resource.get("timePartitioning")
    if not partitioning:
        return
    connection.execute(
        f"INSERT OR REPLACE INTO {METADATA_TABLE} VALUES (?, ?, ?, ?)",
        [
            dataset_id,
            table_id,
            partitioning.get("type", "DAY").upper(),
            partitioning.get("field"),
        ],
    )


def _create(connection, dataset_id: str, table_id: str, resource: dict) -> bool:
    """Create the table if it does not exist. Returns whether it did."""
    if _columns(connection, dataset_id, table_id):
        return False
    fields = resource.get("schema", {}).get("fields", [])
    if not fields:
        raise ValueError(f"Table {dataset_id}.{table_id} needs a schema")
    columns = ", ".join(f"{_quote(f['name'])} {column_type(f)}" for f in fields)
    connection.execute(f"CREATE SCHEMA IF NOT EXISTS {_quote(dataset_id)}")
    connection.execute(f"CREATE TABLE {_table_name(dataset_id, table_id)} ({columns})")
    _save_partitioning(connection, dataset_id, table_id, resource)
    return True


def create_table(
    dataset_id: str,
    table_id: str,
    project_id: str | None = None,
    table_resource: dict | None = None,
    if_exists: str = "log",
    **_,
) -> str:
    """Create a table. An existing table is kept, or is an error with
    ``if_exists="fail"``. Returns its id."""
    resource = _without_none(table_resource or {})
    with connect() as connection:
        created = _create(connection, dataset_id, table_id, resource)
    if created:
        log.info("Created table %s.%s in the DuckDB warehouse", dataset_id, table_id)
    elif if_exists == "fail":
        raise ValueError(f"Table {dataset_id}.{table_id} already exists")
    return f"{dataset_id}.{table_id}"


def update_table(dataset_id: str, table_id: str, table_resource: dict, **_) -> str:
    """Add the schema's new columns and keep the partitioning. Descriptions
    and policy tags have no DuckDB equivalent."""
    table_resource = _without_none(table_resource)
    with connect() as connection:
        existing = set(_columns(connection, dataset_id, table_id))
        if not existing:
            raise ValueError(f"Table {dataset_id}.{table_id} does not exist")
        for field in table_resource.get("schema", {}).get("fields", []):
            if field["name"] not in existing:
                connection.execute(
                    f"ALTER TABLE {_table_name(dataset_id, table_id)} ADD COLUMN "
                    f"{_quote(field['name'])} {column_type(field)}"
                )
        _save_partitioning(connection, dataset_id, table_id, table_resource)
    return f"{dataset_id}.{table_id}"


# ---------------------------------------------------------------------------
# Jobs
# ---------------------------------------------------------------------------
def insert_job(configuration: dict, **_) -> str:
    """Run a load job. Returns the number of rows loaded."""
    configuration = _without_none(configuration)
    kinds = [
        kind for kind in ("load", "query", "extract", "copy") if kind in configuration
    ]
    if kinds != ["load"]:
        raise NotImplementedError(
            f"The DuckDB warehouse runs load jobs only, not {kinds or 'this job'}"
        )
    return load(configuration["load"])


def _sources(source_uris: list[str]) -> list[str]:
    files = []
    for uri in source_uris:
        files.extend(sorted(glob.glob(_local_path(uri))))
    return files


def load(config: dict) -> str:
    """Load Parquet files into a table. Returns the number of rows loaded."""
    if config.get("sourceFormat", "CSV").upper() != "PARQUET":
        raise NotImplementedError("The DuckDB warehouse loads PARQUET files only")
    destination = config["destinationTable"]
    dataset_id = destination["datasetId"]
    table_id, _, decorator = destination["tableId"].partition("$")
    table = _table_name(dataset_id, table_id)
    hive = "hivePartitioningOptions" in config
    files = _sources(config.get("sourceUris", []))

    with connect() as connection:
        if not _columns(connection, dataset_id, table_id):
            if config.get("createDisposition", "CREATE_IF_NEEDED") == "CREATE_NEVER":
                raise ValueError(f"Table {dataset_id}.{table_id} does not exist")
            _create(connection, dataset_id, table_id, config)
        columns = _columns(connection, dataset_id, table_id)
        disposition = config.get("writeDisposition", "WRITE_APPEND")
        where, parameters = _partition_filter(
            connection, dataset_id, table_id, decorator
        )
        if disposition == "WRITE_TRUNCATE":
            connection.execute(f"DELETE FROM {table}{where}", parameters)
        elif disposition == "WRITE_EMPTY":
            count = connection.execute(
                f"SELECT count(*) FROM {table}{where}", parameters
            ).fetchone()[0]
            if count:
                raise ValueError(f"{dataset_id}.{table_id} is not empty")
        if not files:
            log.info("No files to load into %s.%s", dataset_id, table_id)
            return "0"
        source = (
            f"read_parquet({json.dumps(files)}, hive_partitioning = {str(hive).lower()}, "
            "hive_types_autocast = false, union_by_name = true)"
        )
        available = set(connection.sql(f"SELECT * FROM {source} LIMIT 0").columns)
        selected = [column for column in columns if column in available]
        names = ", ".join(_quote(column) for column in selected)
        before = connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        connection.execute(
            f"INSERT INTO {table} ({names}) SELECT {names} FROM {source}"
        )
        after = connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    rows = after - before
    log.info(
        "Loaded rows=%d into %s.%s from %d files",
        rows,
        dataset_id,
        table_id,
        len(files),
    )
    return str(rows)


def _partition_filter(connection, dataset_id, table_id, decorator: str):
    """The WHERE clause for a ``$<partition>`` decorator."""
    if not decorator:
        return "", []
    row = connection.execute(
        f"SELECT partition_type, partition_field FROM {METADATA_TABLE} "
        "WHERE dataset = ? AND name = ?",
        [dataset_id, table_id],
    ).fetchone()
    if row is None or row[1] is None:
        raise ValueError(
            f"{dataset_id}.{table_id}${decorator}: the table has no time partitioning"
        )
    partition_type, field = row
    pattern, length = _PARTITION_FORMATS[partition_type]
    if not re.fullmatch(rf"\d{{{length}}}", decorator):
        raise ValueError(f"Invalid {partition_type} partition {decorator!r}")
    unit = partition_type.lower()
    return (
        f" WHERE date_trunc('{unit}', {_quote(field)}) = "
        f"date_trunc('{unit}', strptime(?, '{pattern}'))",
        [decorator],
    )
