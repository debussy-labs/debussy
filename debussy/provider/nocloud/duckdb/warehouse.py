"""The warehouse actions on DuckDB: a database file that stands in for a
cloud warehouse, so pipelines run on a laptop or in CI.

The functions take the neutral params of the ``warehouse.*`` actions
(``debussy.core.contracts.actions.warehouse``) and run DuckDB SQL: tables keep their columns
and time partitioning, loads read Parquet files with ``read_parquet`` (Hive
partitions, write modes, one partition at a time), queries are DuckDB SQL,
and extracts write files with ``COPY ... TO``.

A table ``<catalog>.<schema>.<table>`` is the DuckDB table
``<schema>.<table>``: the catalog is ignored. The SQL of a query is written
in DuckDB's dialect, and names tables ``<schema>.<table>``. The file is
``DEBUSSY__NOCLOUD__WAREHOUSE``; storage URIs go through the storage root
(``debussy.provider.nocloud.local_uri``). DuckDB comes with the ``nocloud``
extra: ``pip install "debussy[nocloud]"``.
"""

import glob
import json
import logging
import os
import re
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from debussy.core.contracts.actions import warehouse as actions
from debussy.provider.nocloud import (
    STORAGE_ROOT_VARIABLE,
    default_warehouse_path,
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


#: The variable with the environment's catalog, the first level of table names
#: (``debussy.core.config.environment.environment``).
CATALOG_VARIABLE = "DEBUSSY__CATALOG"
#: The catalog when the environment gives none.
DEFAULT_CATALOG = "local"
#: Catalog names DuckDB keeps for itself.
RESERVED_CATALOGS = frozenset({"memory", "system", "temp", "main"})


def attached_catalog() -> str:
    """The name the warehouse file is attached under: the environment's
    catalog, so a query can name a table ``<catalog>.<schema>.<table>`` as the
    pipeline builds it (``{reverse_etl_table_uri}``)."""
    name = os.environ.get(CATALOG_VARIABLE) or DEFAULT_CATALOG
    return DEFAULT_CATALOG if name.lower() in RESERVED_CATALOGS else name


@contextmanager
def connect() -> Iterator:
    """A connection to the warehouse file, in UTC."""
    try:
        import duckdb
    except ImportError:
        raise ImportError(
            'The DuckDB warehouse needs duckdb: pip install "debussy[nocloud]"'
        ) from None
    path = warehouse_path() or default_warehouse_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    # Attached under the environment's catalog, so table names are qualified
    # with it: a schema called "temp" would otherwise clash with DuckDB's temp
    # catalog, and three-part names built by the pipeline resolve.
    connection = duckdb.connect(":memory:")
    try:
        connection.execute(
            f"ATTACH {_literal(str(path))} AS {_quote(attached_catalog())}"
        )
        connection.execute(f"USE {_quote(attached_catalog())}")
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


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _table_name(dataset_id: str, table_id: str) -> str:
    return f"{_quote(attached_catalog())}.{_quote(dataset_id)}.{_quote(table_id)}"


def _split(table: str) -> tuple[str, str]:
    """The schema and table of ``<catalog>.<schema>.<table>`` (or
    ``<schema>.<table>``)."""
    parts = table.split(".")
    if len(parts) == 2:
        return parts[0], parts[1]
    _, schema, table_id = actions.split_table(table)
    return schema, table_id


def column_type(field: dict) -> str:
    """The DuckDB type of a column (``debussy.core.contracts.actions.warehouse``)."""
    kind = field.get("type", "STRING").upper()
    if kind in ("RECORD", "STRUCT"):
        members = ", ".join(
            f"{_quote(member['name'])} {column_type(member)}"
            for member in field.get("fields") or []
        )
        duck_type = f"STRUCT({members})"
    else:
        try:
            duck_type = _TYPES[kind]
        except KeyError:
            raise ValueError(f"Unsupported column type {kind}") from None
    if (field.get("mode") or "").upper() == "REPEATED":
        duck_type += "[]"
    return duck_type


def _columns(connection, dataset_id: str, table_id: str) -> list[str]:
    rows = connection.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ? "
        "ORDER BY ordinal_position",
        [attached_catalog(), dataset_id, table_id],
    ).fetchall()
    return [row[0] for row in rows]


def _save_partitioning(connection, dataset_id, table_id, partitioning) -> None:
    if not partitioning:
        return
    kind = partitioning.get("type", "DAY").upper()
    if kind not in actions.PARTITION_TYPES:
        raise ValueError(f"Unsupported partitioning type {kind}")
    connection.execute(
        f"INSERT OR REPLACE INTO {METADATA_TABLE} VALUES (?, ?, ?, ?)",
        [dataset_id, table_id, kind, partitioning.get("field")],
    )


def _create(connection, dataset_id, table_id, columns, partitioning) -> bool:
    """Create the table if it does not exist. Returns whether it did."""
    if _columns(connection, dataset_id, table_id):
        return False
    if not columns:
        raise ValueError(f"Table {dataset_id}.{table_id} needs columns")
    definition = ", ".join(f"{_quote(c['name'])} {column_type(c)}" for c in columns)
    connection.execute(
        f"CREATE SCHEMA IF NOT EXISTS {_quote(attached_catalog())}.{_quote(dataset_id)}"
    )
    connection.execute(
        f"CREATE TABLE {_table_name(dataset_id, table_id)} ({definition})"
    )
    _save_partitioning(connection, dataset_id, table_id, partitioning)
    return True


def _create_external(connection, dataset_id, table_id, external) -> bool:
    """An external table: a view over the Parquet files under its prefix."""
    if _columns(connection, dataset_id, table_id):
        return False
    source_format = external.get("format", "PARQUET").upper()
    if source_format != "PARQUET":
        raise NotImplementedError("DuckDB external tables read PARQUET files only")
    prefix = _local_path(external["source_uri_prefix"]).rstrip("/")
    hive = str(bool(external.get("hive_partitioning", True))).lower()
    connection.execute(
        f"CREATE SCHEMA IF NOT EXISTS {_quote(attached_catalog())}.{_quote(dataset_id)}"
    )
    connection.execute(
        f"CREATE VIEW {_table_name(dataset_id, table_id)} AS SELECT * FROM "
        f"read_parquet({_literal(prefix + '/**/*.parquet')}, "
        f"hive_partitioning = {hive}, union_by_name = true)"
    )
    return True


def create_table(
    table: str,
    columns: list | None = None,
    partitioning: dict | None = None,
    external: dict | None = None,
    if_exists: str = "log",
    **_,
) -> str:
    """Create a table, or an external table (a view over Parquet files). An
    existing table is kept, or is an error with ``if_exists="fail"``.
    Returns ``<dataset>.<table>``."""
    dataset_id, table_id = _split(table)
    columns = _without_none(columns or [])
    with connect() as connection:
        if external:
            created = _create_external(connection, dataset_id, table_id, external)
        else:
            created = _create(connection, dataset_id, table_id, columns, partitioning)
    if created:
        log.info("Created table %s.%s in the DuckDB warehouse", dataset_id, table_id)
    elif if_exists == "fail":
        raise ValueError(f"Table {dataset_id}.{table_id} already exists")
    return f"{dataset_id}.{table_id}"


def update_table(
    table: str, columns: list | None = None, partitioning: dict | None = None, **_
) -> str:
    """Add the new columns and keep the partitioning. Descriptions and policy
    tags have no DuckDB equivalent. Returns ``<dataset>.<table>``."""
    dataset_id, table_id = _split(table)
    with connect() as connection:
        existing = set(_columns(connection, dataset_id, table_id))
        if not existing:
            raise ValueError(f"Table {dataset_id}.{table_id} does not exist")
        for column in _without_none(columns or []):
            if column["name"] not in existing:
                connection.execute(
                    f"ALTER TABLE {_table_name(dataset_id, table_id)} ADD COLUMN "
                    f"{_quote(column['name'])} {column_type(column)}"
                )
        _save_partitioning(connection, dataset_id, table_id, partitioning)
    return f"{dataset_id}.{table_id}"


# ---------------------------------------------------------------------------
# Loads
# ---------------------------------------------------------------------------
def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sources(source_uris: list[str]) -> list[str]:
    files = []
    for uri in source_uris:
        files.extend(sorted(glob.glob(_local_path(uri))))
    return files


def _prepare_write(connection, dataset_id, table_id, partition, write_mode):
    """Apply ``write_mode`` to the table, or to its ``partition``."""
    table = _table_name(dataset_id, table_id)
    where, parameters = _partition_filter(connection, dataset_id, table_id, partition)
    if write_mode == "truncate":
        connection.execute(f"DELETE FROM {table}{where}", parameters)
    elif write_mode == "empty":
        count = connection.execute(
            f"SELECT count(*) FROM {table}{where}", parameters
        ).fetchone()[0]
        if count:
            raise ValueError(f"{dataset_id}.{table_id} is not empty")


def _count(connection, dataset_id, table_id) -> int:
    table = _table_name(dataset_id, table_id)
    return connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def load(
    table: str,
    source_uris: list[str] | str,
    source_format: str = "PARQUET",
    partition: str | None = None,
    hive_partitioning_prefix: str | None = None,
    columns: list | None = None,
    write_mode: str | None = "append",
    create_mode: str | None = "if_needed",
    **_,
) -> str:
    """Load Parquet files into a table, or into one ``partition`` of it.
    Returns the number of rows loaded."""
    if source_format.upper() != "PARQUET":
        raise NotImplementedError("The DuckDB warehouse loads PARQUET files only")
    write_mode = actions.check_write_mode(write_mode) or "append"
    create_mode = actions.check_create_mode(create_mode) or "if_needed"
    dataset_id, table_id = _split(table)
    if isinstance(source_uris, str):
        source_uris = [source_uris]
    hive = hive_partitioning_prefix is not None
    files = _sources(source_uris)

    with connect() as connection:
        if not _columns(connection, dataset_id, table_id):
            if create_mode == "never":
                raise ValueError(f"Table {dataset_id}.{table_id} does not exist")
            _create(connection, dataset_id, table_id, _without_none(columns), None)
        _prepare_write(connection, dataset_id, table_id, partition, write_mode)
        if not files:
            log.info("No files to load into %s.%s", dataset_id, table_id)
            return "0"
        source = (
            f"read_parquet({json.dumps(files)}, hive_partitioning = {str(hive).lower()}, "
            "hive_types_autocast = false, union_by_name = true)"
        )
        existing = _columns(connection, dataset_id, table_id)
        available = set(connection.sql(f"SELECT * FROM {source} LIMIT 0").columns)
        selected = [column for column in existing if column in available]
        names = ", ".join(_quote(column) for column in selected)
        before = _count(connection, dataset_id, table_id)
        connection.execute(
            f"INSERT INTO {_table_name(dataset_id, table_id)} ({names}) "
            f"SELECT {names} FROM {source}"
        )
        rows = _count(connection, dataset_id, table_id) - before
    log.info(
        "Loaded rows=%d into %s.%s from %d files",
        rows,
        dataset_id,
        table_id,
        len(files),
    )
    return str(rows)


def _partition_filter(connection, dataset_id, table_id, partition: str | None):
    """The WHERE clause for one partition (``20060215`` for a ``DAY``
    partitioning)."""
    if not partition:
        return "", []
    row = connection.execute(
        f"SELECT partition_type, partition_field FROM {METADATA_TABLE} "
        "WHERE dataset = ? AND name = ?",
        [dataset_id, table_id],
    ).fetchone()
    if row is None or row[1] is None:
        raise ValueError(
            f"{dataset_id}.{table_id}${partition}: the table has no time partitioning"
        )
    partition_type, field = row
    pattern, length = _PARTITION_FORMATS[partition_type]
    if not re.fullmatch(rf"\d{{{length}}}", partition):
        raise ValueError(f"Invalid {partition_type} partition {partition!r}")
    unit = partition_type.lower()
    return (
        f" WHERE date_trunc('{unit}', {_quote(field)}) = "
        f"date_trunc('{unit}', strptime(?, '{pattern}'))",
        [partition],
    )


# ---------------------------------------------------------------------------
# Queries and extracts
# ---------------------------------------------------------------------------
def query(
    sql: str,
    destination_table: str | None = None,
    write_mode: str | None = None,
    create_mode: str | None = "if_needed",
    partitioning: dict | None = None,
    **_,
) -> str:
    """Run a DuckDB query. With ``destination_table``, write its rows there
    (``write_mode`` ``append``, ``truncate`` or ``empty``, the default),
    creating the table if needed. Returns the number of rows written, or
    ``0`` without a destination."""
    write_mode = actions.check_write_mode(write_mode) or "empty"
    create_mode = actions.check_create_mode(create_mode) or "if_needed"
    sql = sql.strip().rstrip(";")
    with connect() as connection:
        if destination_table is None:
            connection.execute(sql)
            log.info("Ran a query in the DuckDB warehouse")
            return "0"
        dataset_id, table_id = _split(destination_table)
        table = _table_name(dataset_id, table_id)
        if not _columns(connection, dataset_id, table_id):
            if create_mode == "never":
                raise ValueError(f"Table {dataset_id}.{table_id} does not exist")
            connection.execute(
                f"CREATE SCHEMA IF NOT EXISTS {_quote(attached_catalog())}.{_quote(dataset_id)}"
            )
            connection.execute(f"CREATE TABLE {table} AS SELECT * FROM ({sql}) LIMIT 0")
            _save_partitioning(connection, dataset_id, table_id, partitioning)
        _prepare_write(connection, dataset_id, table_id, None, write_mode)
        before = _count(connection, dataset_id, table_id)
        connection.execute(f"INSERT INTO {table} BY NAME SELECT * FROM ({sql})")
        rows = _count(connection, dataset_id, table_id) - before
    log.info("Wrote rows=%d into %s.%s", rows, dataset_id, table_id)
    return str(rows)


_COPY_FORMATS = {"CSV": "csv", "PARQUET": "parquet", "NEWLINE_DELIMITED_JSON": "json"}


def _destination(uri: str) -> str:
    """The local file of a destination URI. A ``*`` (BigQuery's file
    number) becomes ``000000000000``, BigQuery's first file."""
    path = _local_path(uri).replace("*", "000000000000")
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    return path


def extract(
    table: str,
    destination_uris: list[str] | str,
    format: str = "CSV",
    field_delimiter: str | None = ",",
    print_header: bool | None = True,
    compression: str | None = None,
    **_,
) -> str:
    """Write a table to a file with ``COPY ... TO``: ``CSV``, ``PARQUET`` or
    ``NEWLINE_DELIMITED_JSON``. Returns the file's path."""
    file_format = format.upper()
    if file_format not in _COPY_FORMATS:
        raise NotImplementedError(
            f"The DuckDB warehouse extracts {sorted(_COPY_FORMATS)}, not {format}"
        )
    if isinstance(destination_uris, str):
        destination_uris = [destination_uris]
    if len(destination_uris) != 1:
        raise ValueError("The DuckDB warehouse extracts to one destination URI")
    dataset_id, table_id = _split(table)
    path = _destination(destination_uris[0])
    options = [f"FORMAT {_COPY_FORMATS[file_format]}"]
    if file_format == "CSV":
        options.append(f"DELIMITER {_literal(field_delimiter or ',')}")
        options.append(f"HEADER {str(print_header is not False).lower()}")
    if compression and compression.upper() != "NONE":
        options.append(f"COMPRESSION {compression.lower()}")
    with connect() as connection:
        connection.execute(
            f"COPY (SELECT * FROM {_table_name(dataset_id, table_id)}) "
            f"TO {_literal(path)} ({', '.join(options)})"
        )
    log.info("Extracted %s.%s to %s", dataset_id, table_id, path)
    return path


# ---------------------------------------------------------------------------
# Schemas (debussy env check / create)
# ---------------------------------------------------------------------------
def schema_exists(catalog: str, schema: str, connection_id=None, location=None) -> bool:
    """Whether the schema exists in the DuckDB file. ``catalog`` is ignored:
    the file is the catalog. A missing file has no schemas (and is not
    created)."""
    if not (warehouse_path() or default_warehouse_path()).exists():
        return False
    with connect() as connection:
        row = connection.execute(
            "SELECT 1 FROM information_schema.schemata "
            "WHERE catalog_name = ? AND schema_name = ?",
            [attached_catalog(), schema],
        ).fetchone()
    return row is not None


def create_schema(catalog: str, schema: str, connection_id=None, location=None) -> str:
    """Create the schema in the DuckDB file (and the file, if missing)."""
    with connect() as connection:
        connection.execute(f"CREATE SCHEMA IF NOT EXISTS {_quote(schema)}")
    return schema
