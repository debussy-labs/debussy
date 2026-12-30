"""The ``warehouse.load``, ``query`` and ``extract`` actions on DuckDB.

Loads read Parquet files with ``read_parquet`` (Hive partitions, write modes, one
partition at a time), queries are DuckDB SQL, and extracts write files with ``COPY ...
TO``.
"""

import glob
import json
import logging
import os
import re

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
from debussy.provider.cloud.nocloud.duckdb.tables import (
    create_if_missing,
    save_partitioning,
    table_columns,
)

log = logging.getLogger(__name__)

_PARTITION_FORMATS = {
    "YEAR": ("%Y", 4),
    "MONTH": ("%Y%m", 6),
    "DAY": ("%Y%m%d", 8),
    "HOUR": ("%Y%m%d%H", 10),
}


def _sources(source_uris: list[str]) -> list[str]:
    files = []
    for uri in source_uris:
        files.extend(sorted(glob.glob(local_path(uri))))
    return files


def _prepare_write(connection, dataset_id, table_id, partition, write_mode):
    """Apply ``write_mode`` to the table, or to its ``partition``."""
    table = table_name(dataset_id, table_id)
    where, parameters = _partition_filter(connection, dataset_id, table_id, partition)
    if write_mode == "truncate":
        if not where:
            log.warning("truncate without a partition deletes every row of %s", table)
        connection.execute(f"DELETE FROM {table}{where}", parameters)
    elif write_mode == "empty":
        count = connection.execute(
            f"SELECT count(*) FROM {table}{where}", parameters
        ).fetchone()[0]
        if count:
            raise ValueError(f"{dataset_id}.{table_id} is not empty")


def _count(connection, dataset_id, table_id) -> int:
    table = table_name(dataset_id, table_id)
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
    type_system: str | None = None,
    **_,
) -> str:
    """Load Parquet files into a table, or into one ``partition`` of it.

    Returns the number of rows loaded.
    """
    if source_format.upper() != "PARQUET":
        raise NotImplementedError("The DuckDB warehouse loads PARQUET files only")
    write_mode = actions.check_write_mode(write_mode) or "append"
    create_mode = actions.check_create_mode(create_mode) or "if_needed"
    dataset_id, table_id = split(table)
    columns = types.iso_columns(columns, type_system)
    if isinstance(source_uris, str):
        source_uris = [source_uris]
    hive = hive_partitioning_prefix is not None
    files = _sources(source_uris)

    with connect() as connection:
        if not table_columns(connection, dataset_id, table_id):
            if create_mode == "never":
                raise ValueError(f"Table {dataset_id}.{table_id} does not exist")
            create_if_missing(
                connection, dataset_id, table_id, without_none(columns), None
            )
        _prepare_write(connection, dataset_id, table_id, partition, write_mode)
        if not files:
            log.info("No files to load into %s.%s", dataset_id, table_id)
            return "0"
        source = (
            f"read_parquet({json.dumps(files)}, hive_partitioning = {str(hive).lower()}, "
            "hive_types_autocast = false, union_by_name = true)"
        )
        existing = table_columns(connection, dataset_id, table_id)
        available = set(connection.sql(f"SELECT * FROM {source} LIMIT 0").columns)
        selected = [column for column in existing if column in available]
        names = ", ".join(quote(column) for column in selected)
        before = _count(connection, dataset_id, table_id)
        connection.execute(
            f"INSERT INTO {table_name(dataset_id, table_id)} ({names}) "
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
    """The WHERE clause for one partition.

    For example ``20060215`` for a ``DAY`` partitioning.
    """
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
        f" WHERE date_trunc('{unit}', {quote(field)}) = "
        f"date_trunc('{unit}', strptime(?, '{pattern}'))",
        [partition],
    )


def query(
    sql: str,
    destination_table: str | None = None,
    write_mode: str | None = None,
    create_mode: str | None = "if_needed",
    partitioning: dict | None = None,
    partition: str | None = None,
    **_,
) -> str:
    """Run a DuckDB query.

    With ``destination_table``, write its rows there (``write_mode`` ``append``,
    ``truncate`` or ``empty``, the default, on the table or on its ``partition``),
    creating the table if needed. ``truncate`` without a partition replaces the table,
    with the columns of the query. A query that fails leaves the table as it was. Returns
    the number of rows written, or ``0`` without a destination.
    """
    write_mode = actions.check_write_mode(write_mode) or "empty"
    create_mode = actions.check_create_mode(create_mode) or "if_needed"
    # The line break ends a comment on the last line.
    sql = sql.strip().rstrip(";") + "\n"
    with connect() as connection:
        if destination_table is None:
            connection.execute(sql)
            log.info("Ran a query in the DuckDB warehouse")
            return "0"
        dataset_id, table_id = split(destination_table)
        table = table_name(dataset_id, table_id)
        connection.execute("BEGIN TRANSACTION")
        if not table_columns(connection, dataset_id, table_id):
            if create_mode == "never":
                raise ValueError(f"Table {dataset_id}.{table_id} does not exist")
            connection.execute(
                f"CREATE SCHEMA IF NOT EXISTS {quote(attached_catalog())}.{quote(dataset_id)}"
            )
            connection.execute(f"CREATE TABLE {table} AS SELECT * FROM ({sql}) LIMIT 0")
            save_partitioning(connection, dataset_id, table_id, partitioning)
        if write_mode == "truncate" and not partition:
            log.warning("truncate without a partition deletes every row of %s", table)
            connection.execute(
                f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM ({sql})"
            )
            save_partitioning(connection, dataset_id, table_id, partitioning)
            rows = _count(connection, dataset_id, table_id)
        else:
            _prepare_write(connection, dataset_id, table_id, partition, write_mode)
            before = _count(connection, dataset_id, table_id)
            connection.execute(f"INSERT INTO {table} BY NAME SELECT * FROM ({sql})")
            rows = _count(connection, dataset_id, table_id) - before
        connection.execute("COMMIT")
    log.info("Wrote rows=%d into %s.%s", rows, dataset_id, table_id)
    return str(rows)


_COPY_FORMATS = {"CSV": "csv", "PARQUET": "parquet", "NEWLINE_DELIMITED_JSON": "json"}


def _destination(uri: str) -> str:
    """The local file of a destination URI.

    A ``*`` (BigQuery's file number) becomes ``000000000000``, BigQuery's first file.
    """
    path = local_path(uri).replace("*", "000000000000")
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
    """Write a table to a file with ``COPY ... TO``.

    The format is ``CSV``, ``PARQUET`` or ``NEWLINE_DELIMITED_JSON``. Returns the file's
    path.
    """
    file_format = format.upper()
    if file_format not in _COPY_FORMATS:
        raise NotImplementedError(
            f"The DuckDB warehouse extracts {sorted(_COPY_FORMATS)}, not {format}"
        )
    if isinstance(destination_uris, str):
        destination_uris = [destination_uris]
    if len(destination_uris) != 1:
        raise ValueError("The DuckDB warehouse extracts to one destination URI")
    dataset_id, table_id = split(table)
    path = _destination(destination_uris[0])
    options = [f"FORMAT {_COPY_FORMATS[file_format]}"]
    if file_format == "CSV":
        options.append(f"DELIMITER {literal(field_delimiter or ',')}")
        options.append(f"HEADER {str(print_header is not False).lower()}")
    if compression and compression.upper() != "NONE":
        options.append(f"COMPRESSION {compression.lower()}")
    with connect() as connection:
        connection.execute(
            f"COPY (SELECT * FROM {table_name(dataset_id, table_id)}) "
            f"TO {literal(path)} ({', '.join(options)})"
        )
    log.info("Extracted %s.%s to %s", dataset_id, table_id, path)
    return path
