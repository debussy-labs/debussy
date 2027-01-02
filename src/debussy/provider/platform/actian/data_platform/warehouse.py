"""The warehouse actions on Actian.

They are the Actian Data Platform Warehouse and the Actian Analytics Engine
(``warehouse: {type: actian}``).

One function per ``warehouse.*`` action
(``debussy.core.contracts.actions.warehouse``), plus the schema functions of
``debussy env check`` and ``create``. They run SQL over the warehouse's
connection (``debussy.provider.platform.actian.connection``: ODBC or JDBC), from the
local orchestrator, or on Airflow in ``DebussyActionOperator`` (no Airflow
provider has Actian operators).

* ``create_table``: ``CREATE TABLE``; an external table is ``CREATE
  EXTERNAL TABLE ... USING SPARK`` over the files under its prefix. The time
  partitioning is kept in a table of the schema (``debussy_partitioning``):
  Actian partitions by hash, so a partition is a time range of its field.
* ``load``: the warehouse reads the Parquet files itself, through a temporary
  external table; the Hive partition values of the files' path
  (``_load_flag=incr/...``) are inserted as constants. The warehouse needs
  read access to the bucket (on the Actian Data Platform, the cloud storage
  credentials of the warehouse).
* ``query``: Actian SQL, into a destination table or not.
* ``extract``: the rows are read over the connection and written as files
  (CSV, Parquet or JSON lines) with the storage's credentials, sharded like
  BigQuery's (``<name>-000000000000.parquet``...) when the URI has a ``*``.

The SQL of a query is Actian's dialect. An Actian schema belongs to a user, so
every table is in the connection user's schema and a dataset prefixes its tables'
names (``debussy_raw.film_actor`` is ``"<user>"."raw__film_actor"``,
see ``debussy.provider.platform.actian.data_platform.sql``). A query names its
tables as on any warehouse (``debussy_raw.film_actor``): the unquoted names after
``FROM``, ``JOIN``... are rewritten to the user's schema.
"""

import io
import json
import logging
import os
import re
import secrets
from collections.abc import Iterable
from urllib.parse import unquote

from debussy.core.contracts import types
from debussy.core.contracts.actions import warehouse as actions
from debussy.core.contracts.rows import Rows, first_rows
from debussy.provider.platform.actian import WAREHOUSE_FILE_TYPES
from debussy.provider.platform.actian.catalog import describe
from debussy.provider.platform.actian.catalog import tables as catalog_tables
from debussy.provider.platform.actian.connection import READ_ONLY_SESSION
from debussy.provider.platform.actian.data_platform import comments
from debussy.provider.platform.actian.data_platform import sql as db
from debussy.provider.platform.actian.data_platform.sql import quote, table_name
from debussy.provider.platform.actian.types import column_type

log = logging.getLogger(__name__)

#: The storage connection of an extract, when the environment has one
#: (``debussy.core.config.environment``).
STORAGE_CONNECTION_VARIABLE = "DEBUSSY__STORAGE_CONNECTION_ID"
#: Rows per file of a sharded extract.
EXTRACT_BATCH_ROWS = 100_000
#: Longer than any time as text, ``9999-12-31 23:59:59.999999999+14:00``.
EXACT_TIME_LENGTH = 40

__all__ = [
    "column_type",
    "create_schema",
    "create_table",
    "extract",
    "load",
    "query",
    "read",
    "schema_exists",
    "tables",
    "update_table",
]


def _run(connection_id, work):
    """Run ``work(cursor)`` in one transaction, and return its result."""
    connection = db.open_connection(connection_id)
    try:
        cursor = connection.cursor()
        try:
            result = work(cursor)
        finally:
            cursor.close()
        connection.commit()
        return result
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


# -- schemas (debussy env) ------------------------------------------------
def schema_exists(catalog: str, schema: str, connection_id=None, location=None) -> bool:
    """Whether the schema exists in the database.

    ``catalog`` is the database, which the connection names.
    """
    schema = db.owner(connection_id) or schema
    return _run(connection_id, lambda cursor: db.schema_exists(cursor, schema))


def create_schema(catalog: str, schema: str, connection_id=None, location=None) -> str:
    """Create the connection user's schema, which holds every dataset's tables."""
    schema = db.owner(connection_id) or schema
    _run(connection_id, lambda cursor: db.ensure_schema(cursor, schema))
    return schema


# -- to explore it --------------------------------------------------------
def tables(catalog: str, schemas: list[str], connection_id=None) -> list[str]:
    """The tables of the connection's user.

    The ones of the datasets ``schemas`` have the name that a pipeline gives them.
    """
    owner = db.owner(connection_id)
    connection = db.open_connection(connection_id)
    try:
        names = catalog_tables(connection, owner)
    finally:
        connection.close()
    datasets = {db.locate(schema, "", owner)[1].lower(): schema for schema in schemas}
    found = []
    for name in names:
        prefix, separator, table = name.partition(db.DATASET_SEPARATOR)
        dataset = datasets.get(f"{prefix}{separator}".lower())
        if dataset and table:
            found.append(f"{dataset}.{table}")
        elif name != db.PARTITIONING_TABLE:
            found.append(table_name(owner, name) if owner else quote(name))
    return sorted(found)


def columns(
    tables: Iterable[str], connection_id=None
) -> dict[str, list[tuple[str, str]]]:
    """The names and the types of the columns of each of ``tables``."""
    owner = db.owner(connection_id)
    connection = db.open_connection(connection_id)
    try:
        return {
            table: [
                (column.name, column.type.lower())
                for column in describe(
                    connection, db.rewrite(f"SELECT * FROM {table}", owner)
                )
            ]
            for table in tables
        }
    finally:
        connection.close()


def read(query: str, limit: int, connection_id=None) -> Rows:
    """The first rows of ``query``, in a session that is read-only."""
    text = db.rewrite(query, db.owner(connection_id))
    connection = db.open_connection(connection_id)
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(READ_ONLY_SESSION)
            cursor.execute(text)
            return first_rows(cursor, limit)
        finally:
            cursor.close()
    finally:
        connection.close()


# -- tables ---------------------------------------------------------------
def reference(uri: str) -> str:
    """A storage URI as the warehouse's Spark-based external tables read it.

    S3 goes through Hadoop's S3A (``s3://`` -> ``s3a://``); ``gs://`` and ``abfss://``
    stay as they are.
    """
    if uri.startswith("s3://"):
        return "s3a://" + uri[len("s3://") :]
    return uri


def _external_reference(external: dict) -> str:
    return reference(external["source_uri_prefix"].rstrip("/") + "/")


def create_table(
    table: str,
    columns: list | None = None,
    partitioning: dict | None = None,
    external: dict | None = None,
    if_exists: str = "log",
    connection_id: str | None = None,
    type_system: str | None = None,
    description: str | None = None,
    **_,
) -> str:
    """Create a table, or an external table over Parquet files.

    An existing table is kept, or is an error with ``if_exists="fail"``. Returns
    ``<schema>.<table>``.
    """
    schema, name = db.resolve(table, connection_id)
    columns = types.iso_columns(columns, type_system) or []

    def work(cursor):
        if db.table_columns(cursor, schema, name):
            return False
        if not columns:
            raise ValueError(f"Table {schema}.{name} needs columns")
        db.ensure_schema(cursor, schema)
        if external:
            file_format = (external.get("format") or "PARQUET").lower()
            cursor.execute(
                f"CREATE EXTERNAL TABLE {table_name(schema, name)} "
                f"({db.definition(columns)}) USING SPARK WITH "
                f"REFERENCE={db.literal(_external_reference(external))}, "
                f"FORMAT={db.literal(file_format)}"
            )
        else:
            cursor.execute(
                f"CREATE TABLE {table_name(schema, name)} ({db.definition(columns)})"
            )
            db.save_partitioning(cursor, schema, name, partitioning)
        return True

    created = _run(connection_id, work)
    if created:
        comments.save(connection_id, schema, name, columns, description)
        log.info("Created table %s.%s in the Actian warehouse", schema, name)
    elif if_exists == "fail":
        raise ValueError(f"Table {schema}.{name} already exists")
    return f"{schema}.{name}"


def update_table(
    table: str,
    columns: list | None = None,
    partitioning: dict | None = None,
    connection_id: str | None = None,
    type_system: str | None = None,
    description: str | None = None,
    **_,
) -> str:
    """Add new columns, update comments and keep the partitioning.

    Returns ``<schema>.<table>``.
    """
    schema, name = db.resolve(table, connection_id)
    columns = types.iso_columns(columns, type_system) or []

    def work(cursor):
        existing = {
            column.lower() for column, _ in db.table_columns(cursor, schema, name)
        }
        if not existing:
            raise ValueError(f"Table {schema}.{name} does not exist")
        for column in columns:
            if column["name"].lower() not in existing:
                cursor.execute(
                    f"ALTER TABLE {table_name(schema, name)} ADD COLUMN "
                    f"{quote(column['name'])} {column_type(column)}"
                )
        db.save_partitioning(cursor, schema, name, partitioning)

    _run(connection_id, work)
    comments.save(connection_id, schema, name, columns, description)
    return f"{schema}.{name}"


# -- loads ----------------------------------------------------------------
def hive_values(uri: str, prefix: str | None) -> dict[str, str]:
    """The Hive partition values in ``uri``'s path after ``prefix``.

    ``.../_load_flag=incr/_ts_window_start=2006-02-15 00:00:00/*.parquet`` gives
    ``{"_load_flag": "incr", "_ts_window_start": "2006-02-15 00:00:00"}``.
    """
    if not prefix:
        return {}
    rest = uri[len(prefix.rstrip("/")) :] if uri.startswith(prefix.rstrip("/")) else uri
    values = {}
    for segment in rest.strip("/").split("/"):
        key, separator, value = segment.partition("=")
        if separator and key:
            values[key] = unquote(value)
    return values


#: A timestamp as a path may hold it, ``2006-02-15T00-00-00``: no space, no ``:``.
_PATH_TIMESTAMP = re.compile(r"^(\d{4}-\d{2}-\d{2})[T_ ](\d{2})[-:](\d{2})[-:](\d{2})")


def _constant(value: str, kind: str) -> str:
    """A Hive partition value as a constant of its column's type.

    A timestamp written for a path (``2006-02-15T00-00-00``) becomes
    ``2006-02-15 00:00:00``, and a ``+HHMM`` offset ``+HH:MM``, which Actian reads.
    """
    text = _PATH_TIMESTAMP.sub(r"\1 \2:\3:\4", value)
    text = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", text)
    return f"CAST({db.literal(text)} AS {kind})"


def _check_readable_path(uri: str) -> None:
    """Refuse a path Actian's Hadoop-based reader cannot open.

    Hadoop takes no ``:`` and no whitespace in the name of a folder or file; it
    fails with ``Relative path in absolute URI``, deep in the warehouse. Write the
    raw vault's partition folders without them (``data_partitioning.
    storage_partition_schema``), for example ``%Y-%m-%dT%H-%M-%S``.
    """
    path = uri.split("://", 1)[-1]
    if ":" in path or any(character.isspace() for character in path):
        raise ValueError(
            f"The Actian warehouse reads {uri} through Hadoop, which takes no ':' or "
            "space in a path. Set data_partitioning.storage_partition_schema so the "
            "folders have none, for example "
            "_ts_window_start={{ data_interval_start.strftime('%Y-%m-%dT%H-%M-%S') }}"
        )


def _file_type(text: str) -> str:
    """The ISO type of a column of the ISO type ``text`` in the raw vault's files."""
    kind = types.parse(text)
    if types.is_exact_time(kind):
        return f"VARCHAR({EXACT_TIME_LENGTH})"
    return WAREHOUSE_FILE_TYPES["actian"].get(kind.name, text)


def load(
    table: str,
    source_uris: list[str] | str,
    source_format: str = "PARQUET",
    partition: str | None = None,
    hive_partitioning_prefix: str | None = None,
    columns: list | None = None,
    write_mode: str | None = "append",
    create_mode: str | None = "if_needed",
    connection_id: str | None = None,
    type_system: str | None = None,
    **_,
) -> str:
    """Load Parquet files into a table, or into one ``partition`` of it.

    It goes through a temporary external table. Returns the number of rows loaded.
    """
    if source_format.upper() != "PARQUET":
        raise NotImplementedError("The Actian warehouse loads PARQUET files only")
    write_mode = actions.check_write_mode(write_mode) or "append"
    create_mode = actions.check_create_mode(create_mode) or "if_needed"
    schema, name = db.resolve(table, connection_id)
    if isinstance(source_uris, str):
        source_uris = [source_uris]
    if len(source_uris) != 1:
        raise ValueError("The Actian warehouse loads one source URI at a time")
    source_uri = source_uris[0]
    _check_readable_path(source_uri)
    file_columns = types.iso_columns(columns, type_system) or []
    if not file_columns:
        raise ValueError(f"Loading {schema}.{name} needs the files' columns")
    stored = [{**column, "type": _file_type(column["type"])} for column in file_columns]
    partitions = hive_values(source_uri, hive_partitioning_prefix)
    staging = f"debussy_load_{secrets.token_hex(6)}"

    def work(cursor):
        existing = db.table_columns(cursor, schema, name)
        created = not existing
        if created:
            if create_mode == "never":
                raise ValueError(f"Table {schema}.{name} does not exist")
            db.ensure_schema(cursor, schema)
            cursor.execute(
                f"CREATE TABLE {table_name(schema, name)} ({db.definition(file_columns)})"
            )
            existing = db.table_columns(cursor, schema, name)
        types = {column.lower(): kind for column, kind in existing}
        db.prepare_write(cursor, schema, name, partition, write_mode)
        cursor.execute(
            f"CREATE EXTERNAL TABLE {table_name(schema, staging)} "
            f"({db.definition(stored)}) USING SPARK WITH "
            f"REFERENCE={db.literal(reference(source_uri))}, FORMAT='parquet'"
        )
        try:
            targets, values = [], []
            for column, file_column in zip(file_columns, stored, strict=True):
                if column["name"].lower() in types:
                    value = quote(column["name"])
                    targets.append(value)
                    if file_column["type"] != column["type"]:
                        value = f"CAST({value} AS {column_type(column)})"
                    values.append(value)
            for key, value in partitions.items():
                if key.lower() in types and key.lower() not in {
                    c["name"].lower() for c in file_columns
                }:
                    targets.append(quote(key))
                    values.append(_constant(value, types[key.lower()]))
            cursor.execute(
                f"INSERT INTO {table_name(schema, name)} ({', '.join(targets)}) "
                f"SELECT {', '.join(values)} FROM {table_name(schema, staging)}"
            )
            return cursor.rowcount, created
        finally:
            cursor.execute(f"DROP TABLE {table_name(schema, staging)}")

    rows, created = _run(connection_id, work)
    if created:
        comments.save(connection_id, schema, name, file_columns, None)
    log.info("Loaded rows=%s into %s.%s from %s", rows, schema, name, source_uri)
    return str(rows)


# -- queries --------------------------------------------------------------
def _create_as(cursor, target: str, text: str) -> None:
    """Create the table ``target``, empty, with the columns of the query ``text``."""
    # The line break ends a comment on the last line.
    cursor.execute(
        f"CREATE TABLE {target} AS SELECT * FROM ({text}\n) debussy_query WHERE 1 = 0"
    )


def _query_layout(cursor, schema: str, text: str) -> list[tuple]:
    """The columns a table made of the query ``text`` has (``sql.table_layout``)."""
    name = f"debussy_query_{secrets.token_hex(6)}"
    _create_as(cursor, table_name(schema, name), text)
    layout = db.table_layout(cursor, schema, name)
    cursor.execute(f"DROP TABLE {table_name(schema, name)}")
    return layout


def query(
    sql: str,
    destination_table: str | None = None,
    write_mode: str | None = None,
    create_mode: str | None = "if_needed",
    partitioning: dict | None = None,
    partition: str | None = None,
    connection_id: str | None = None,
    **_,
) -> str:
    """Run an Actian query.

    With ``destination_table``, write its rows there (``write_mode`` ``append``,
    ``truncate`` or ``empty``, the default, on the table or on its ``partition``),
    creating the table if needed. ``truncate`` without a partition replaces the table,
    with the columns of the query. Returns the number of rows written, or ``0`` without a
    destination.

    The tables the SQL names as ``<dataset>.<table>`` (or
    ``<catalog>.<dataset>.<table>``) are read from the connection user's schema,
    as ``sql.rewrite`` names them.
    """
    text = db.rewrite(sql.strip().rstrip(";"), db.owner(connection_id))
    write_mode = actions.check_write_mode(write_mode) or "empty"
    create_mode = actions.check_create_mode(create_mode) or "if_needed"

    def work(cursor):
        if destination_table is None:
            cursor.execute(text)
            return 0
        schema, name = db.resolve(destination_table, connection_id)
        target = table_name(schema, name)
        exists = bool(db.table_columns(cursor, schema, name))
        columns = ""
        if exists:
            layout = _query_layout(cursor, schema, text)
            replaces = write_mode == "truncate" and not partition
            if replaces and layout != db.table_layout(cursor, schema, name):
                log.info("%s gets the new columns of its query", target)
                cursor.execute(f"DROP TABLE {target}")
                exists = False
            else:
                # By name: the query may give the columns in another order.
                columns = f" ({', '.join(quote(column[0]) for column in layout)})"
        elif create_mode == "never":
            raise ValueError(f"Table {schema}.{name} does not exist")
        if not exists:
            db.ensure_schema(cursor, schema)
            _create_as(cursor, target, text)
            db.save_partitioning(cursor, schema, name, partitioning)
        db.prepare_write(cursor, schema, name, partition, write_mode)
        cursor.execute(
            f"INSERT INTO {target}{columns} SELECT * FROM ({text}\n) debussy_query"
        )
        return cursor.rowcount

    rows = _run(connection_id, work)
    log.info("Ran a query in the Actian warehouse, rows written=%s", rows)
    return str(rows)


# -- extracts -------------------------------------------------------------
_FORMATS = ("CSV", "PARQUET", "NEWLINE_DELIMITED_JSON")


def _serialize(frame, file_format, field_delimiter, print_header, compression):
    import pyarrow as pa
    import pyarrow.parquet as pq

    if file_format == "PARQUET":
        buffer = io.BytesIO()
        codec = (compression or "SNAPPY").lower()
        pq.write_table(
            pa.Table.from_pandas(frame, preserve_index=False),
            buffer,
            compression="none" if codec == "none" else codec,
        )
        return buffer.getvalue()
    if file_format == "CSV":
        text = frame.to_csv(
            index=False, sep=field_delimiter or ",", header=print_header is not False
        )
    else:
        text = frame.to_json(orient="records", lines=True, date_format="iso")
    data = text.encode("utf-8")
    if compression and compression.upper() == "GZIP":
        import gzip

        data = gzip.compress(data)
    return data


def extract(
    table: str,
    destination_uris: list[str] | str,
    format: str = "CSV",
    field_delimiter: str | None = ",",
    print_header: bool | None = True,
    compression: str | None = None,
    connection_id: str | None = None,
    **_,
) -> str:
    """Write a table to files: ``CSV``, ``PARQUET`` or ``NEWLINE_DELIMITED_JSON``.

    A ``*`` in the URI is the file number, as BigQuery writes it (``000000000000``...),
    one file per ``EXTRACT_BATCH_ROWS`` rows; without one, all rows go in one file.
    Returns the files written, as JSON.
    """
    import pandas as pd

    from debussy.routing import storage

    file_format = format.upper()
    if file_format not in _FORMATS:
        raise NotImplementedError(
            f"The Actian warehouse extracts {list(_FORMATS)}, not {format}"
        )
    if isinstance(destination_uris, str):
        destination_uris = [destination_uris]
    if len(destination_uris) != 1:
        raise ValueError("The Actian warehouse extracts to one destination URI")
    destination = destination_uris[0]
    sharded = "*" in destination
    schema, name = db.resolve(table, connection_id)
    storage_connection = os.environ.get(STORAGE_CONNECTION_VARIABLE)

    def work(cursor):
        cursor.execute(f"SELECT * FROM {table_name(schema, name)}")
        columns = [column[0] for column in cursor.description]
        written, number = [], 0
        while True:
            size = EXTRACT_BATCH_ROWS if sharded else None
            rows = cursor.fetchmany(size) if size else cursor.fetchall()
            if not rows and written:
                break
            frame = pd.DataFrame.from_records([tuple(r) for r in rows], columns=columns)
            uri = destination.replace("*", f"{number:012d}") if sharded else destination
            storage.write_file(
                uri,
                _serialize(
                    frame, file_format, field_delimiter, print_header, compression
                ),
                conn_id=storage_connection,
            )
            written.append(uri)
            number += 1
            if not sharded or len(rows) < EXTRACT_BATCH_ROWS:
                break
        return written

    files = _run(connection_id, work)
    log.info("Extracted %s.%s to %d files", schema, name, len(files))
    return json.dumps(files)
