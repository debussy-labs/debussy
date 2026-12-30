"""Load a file from storage into a relational database table with pandas.

``storage_to_rdbms`` is the local implementation of the ``storage.to_rdbms``
action, the last step of the reverse ETL to a database (on Airflow it is
``StorageToRdbmsOperator``, which reads files with ``read_frame`` too). It:

1. Lists the files matching ``storage_file_uri``, Parquet or CSV
   (``file_format``): a ``gs://`` URI (with the credentials of
   ``storage_conn_id``) or a local path, whose file name may hold ``*`` (the
   warehouse's sharded export, ``part-*.parquet``); ``gs://`` maps to the
   storage root when one is set (``debussy.routing.storage``). Each file is
   downloaded to a temporary folder, one at a time, and read in batches of
   ``batch_size`` rows. Parquet keeps the column types and NULLs.
   In a CSV file empty fields are NULL, which is how BigQuery exports NULL,
   and BigQuery timestamps (``... UTC``) become datetimes.
2. Finds the destination from ``connection`` (``debussy.connections``:
   a secret URI or ``DEBUSSY__CONNECTION__<ID>``).
3. Upserts each batch into ``table_name`` (``<schema>.<table>`` or ``<table>``)
   by the table's primary key, with bound parameters and the statement of the
   database's entry (``upsert_statement`` in ``debussy.routing.rdbms``).

   Each batch is committed on its own, so memory holds one batch whatever
   the table's size. A failed run leaves the batches already committed; a
   rerun upserts them again. A table without a primary key gets plain
   inserts, so a rerun can duplicate its rows. A table that does not exist
   is created from the first batch's columns (pandas ``to_sql``), without a
   key.

   For a database without schemas, such as SQLite, the entry makes the
   ``<schema>`` of the table exist (``attach_schema``).

The database type comes from the connection: its ``url``, else its ``type``
(Airflow's ``conn_type``), else ``rdbms_type``. Drivers are the ones of the
pandas RDBMS ingestion (``debussy.engine.pandas.rdbms``).
"""

import io
import logging
import os
import tempfile
from collections.abc import Iterable, Iterator
from typing import Any

from debussy.connections import resolve_connection
from debussy.engine.pandas.rdbms import connection_url
from debussy.registry.providers import DEFAULT_DATABASE
from debussy.routing import rdbms as rdbms_routing
from debussy.routing.storage import download_file, list_files

log = logging.getLogger(__name__)

#: Rows read and written at a time, unless the pipeline sets ``batch_size``.
DEFAULT_BATCH_SIZE = 50_000


def storage_to_rdbms(
    storage_file_uri: str,
    table_name: str,
    connection: str,
    rdbms_type: str = DEFAULT_DATABASE,
    storage_conn_id: str | None = None,
    field_delimiter: str = ",",
    file_format: str = "csv",
    batch_size: int | None = None,
) -> dict[str, Any]:
    """Upsert the files matching ``storage_file_uri`` into ``table_name``.

    It works in batches of ``batch_size`` rows. Returns the number of rows and files,
    and the table.
    """
    settings = resolve_connection(connection, storage_conn_id=storage_conn_id)
    files = list_files(storage_file_uri, conn_id=storage_conn_id)
    if not files:
        log.info("No files match %s", storage_file_uri)
    frames = iter_files(
        files,
        lambda uri, path: download_file(uri, path, conn_id=storage_conn_id),
        file_format,
        field_delimiter,
        batch_size,
    )
    rows = upsert_frames(settings, table_name, frames, rdbms_type)
    log.info("loaded rows=%d into %s from %d files", rows, table_name, len(files))
    return {"rows": rows, "files": len(files), "table": table_name}


def iter_files(
    files: list[str],
    download,
    file_format: str = "csv",
    field_delimiter: str = ",",
    batch_size: int | None = None,
) -> Iterator:
    """The batches of every file in ``files``, as DataFrames.

    Each file is copied to a temporary folder with ``download(uri, local_path)`` and
    read in batches of ``batch_size`` rows, then deleted.
    """
    with tempfile.TemporaryDirectory() as folder:
        for number, uri in enumerate(files):
            path = os.path.join(folder, f"{number}.{file_format.lower()}")
            log.info("Reading %s", uri)
            download(uri, path)
            try:
                yield from iter_frames(path, file_format, field_delimiter, batch_size)
            finally:
                os.remove(path)


def check_batch_size(batch_size: int | None) -> int:
    """``batch_size``, or ``DEFAULT_BATCH_SIZE``; a positive number."""
    if batch_size is None:
        return DEFAULT_BATCH_SIZE
    batch_size = int(batch_size)
    if batch_size < 1:
        raise ValueError(f"batch_size must be a positive number, not {batch_size}")
    return batch_size


def upsert_frame(settings: dict, table_name: str, frame, rdbms_type: str) -> int:
    """Upsert ``frame`` into ``table_name``; see ``upsert_frames``."""
    return upsert_frames(settings, table_name, [frame], rdbms_type)


def upsert_frames(
    settings: dict, table_name: str, frames: Iterable, rdbms_type: str
) -> int:
    """Upsert ``frames`` into ``table_name``, one transaction per frame.

    ``table_name`` is ``<schema>.<table>`` or ``<table>``, of the database the
    connection ``settings`` describe. Returns the number of rows written.
    """
    db_type = database_type(settings, rdbms_type)
    schema, _, table = table_name.rpartition(".")
    url = connection_url(db_type, settings, settings.get("database") or schema)
    return upsert_batches(url, schema or None, table, frames)


def database_type(settings: dict, default: str) -> str:
    """The database type of the connection ``settings``, one that can be written to."""
    if settings.get("url"):
        from sqlalchemy.engine import make_url

        name = make_url(settings["url"]).get_backend_name()
    else:
        name = settings.get("type") or default
    try:
        return rdbms_routing.destinations()[name.lower()]
    except KeyError:
        raise ValueError(f"Unsupported database type {name!r}") from None


#: How BigQuery exports a TIMESTAMP to CSV: ``2026-12-04 15:42:37.709085 UTC``.
BIGQUERY_TIMESTAMP = r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,6})? UTC$"


def read_frame(data: bytes, file_format: str = "csv", field_delimiter: str = ","):
    """The file ``data``, a ``csv`` or ``parquet`` file, as a DataFrame."""
    file_format = check_file_format(file_format)
    if file_format == "csv":
        return read_csv(data, field_delimiter)
    return read_parquet(data)


def check_file_format(file_format: str) -> str:
    file_format = file_format.lower()
    if file_format not in ("csv", "parquet"):
        raise ValueError(f"Unsupported file format {file_format!r}: use csv or parquet")
    return file_format


def iter_frames(
    path: str,
    file_format: str = "csv",
    field_delimiter: str = ",",
    batch_size: int | None = None,
) -> Iterator:
    """The local file ``path``, a ``csv`` or ``parquet`` file, as DataFrames.

    Each has at most ``batch_size`` rows, converted as ``read_frame`` converts a whole
    file.
    """
    file_format = check_file_format(file_format)
    batch_size = check_batch_size(batch_size)
    if file_format == "parquet":
        import pyarrow.parquet as pq

        parquet = pq.ParquetFile(path)
        try:
            for batch in parquet.iter_batches(batch_size=batch_size):
                yield _parquet_frame(batch.to_pandas())
        finally:
            parquet.close()
        return
    import pandas as pd

    with pd.read_csv(
        path, chunksize=batch_size, **_csv_options(field_delimiter)
    ) as chunks:
        for chunk in chunks:
            yield _csv_frame(chunk)


def read_parquet(data: bytes):
    """The Parquet ``data`` as a DataFrame.

    Time zone aware timestamps are in UTC without a time zone, as ``read_csv`` returns
    them.
    """
    import pandas as pd

    return _parquet_frame(pd.read_parquet(io.BytesIO(data)))


def _parquet_frame(frame):
    import pandas as pd

    for name in frame.columns:
        if isinstance(frame[name].dtype, pd.DatetimeTZDtype):
            frame[name] = frame[name].dt.tz_convert("UTC").dt.tz_localize(None)
    return frame


def _csv_options(field_delimiter: str) -> dict:
    return {
        "encoding": "utf-8",
        "delimiter": field_delimiter,
        "low_memory": False,
        "keep_default_na": False,
        "na_values": [""],
    }


def read_csv(data: bytes, field_delimiter: str = ","):
    """The CSV ``data`` as a DataFrame.

    Only empty fields are NULL, and text columns whose values are all BigQuery
    timestamps become datetimes in UTC without a time zone, which every database
    accepts.
    """
    import pandas as pd

    return _csv_frame(pd.read_csv(io.BytesIO(data), **_csv_options(field_delimiter)))


def _csv_frame(frame):
    import pandas as pd
    from pandas.api.types import is_object_dtype, is_string_dtype

    for name in frame.columns:
        column = frame[name]
        values = column.dropna()
        if values.empty or not (
            is_object_dtype(column.dtype) or is_string_dtype(column.dtype)
        ):
            continue
        if values.astype(str).str.fullmatch(BIGQUERY_TIMESTAMP).all():
            stamps = pd.to_datetime(
                column.str.removesuffix(" UTC"), utc=True, format="ISO8601"
            )
            frame[name] = stamps.dt.tz_localize(None)
    return frame


def records(frame) -> list[dict]:
    """The rows of ``frame`` as dicts of Python values.

    Timestamps are ``datetime``, and NULL is None.
    """
    rows = frame.astype(object).where(frame.notna(), None).to_dict("records")
    return [
        {
            k: v.to_pydatetime() if hasattr(v, "to_pydatetime") else v
            for k, v in row.items()
        }
        for row in rows
    ]


def attach_schema(engine, schema: str | None) -> None:
    """Make ``schema`` exist for ``engine``, on a database without schemas."""
    attach = getattr(rdbms_routing.find(engine.dialect.name), "attach_schema", None)
    if schema and attach is not None:
        attach(engine, schema)


def upsert(url, schema: str | None, table_name: str, frame) -> int:
    """Upsert ``frame`` into the table. Returns the number of rows written."""
    return upsert_batches(url, schema, table_name, [frame])


def upsert_batches(url, schema: str | None, table_name: str, frames: Iterable) -> int:
    """Upsert each of ``frames`` into the table, one transaction per frame.

    The first frame with rows creates a missing table. Returns the number of rows
    written.
    """
    from sqlalchemy import create_engine

    engine = create_engine(url)
    attach_schema(engine, schema)
    table = None
    total = 0
    try:
        for frame in frames:
            if frame.empty:
                continue
            if table is None:
                table = _table(engine, schema, table_name)
                if table is None:
                    log.info("Creating table %s", table_name)
                    with engine.begin() as connection:
                        frame.to_sql(
                            table_name,
                            connection,
                            schema=schema,
                            index=False,
                            method="multi",
                        )
                    table = _table(engine, schema, table_name)
                    total += len(frame)
                    continue
            total += _upsert_frame(engine, table, table_name, frame)
            log.info("Upserted rows=%d into %s so far", total, table_name)
    finally:
        engine.dispose()
    if not total:
        log.info("No rows to load into %s", table_name)
    return total


def _table(engine, schema: str | None, table_name: str):
    """The table, reflected, or None when it does not exist."""
    from sqlalchemy import JSON, MetaData, Table
    from sqlalchemy.exc import NoSuchTableError

    try:
        table = Table(table_name, MetaData(), schema=schema, autoload_with=engine)
    except NoSuchTableError:
        return None
    for column in table.columns:
        if isinstance(column.type, JSON):
            # Without it, a null is written as the JSON value ``null``.
            column.type.none_as_null = True
    return table


def _upsert_frame(engine, table, table_name: str, frame) -> int:
    unknown = set(frame.columns) - set(table.columns.keys())
    if unknown:
        raise ValueError(f"Columns {sorted(unknown)} are not in table {table_name}")
    columns = list(frame.columns)
    statement = upsert_statement(engine.dialect.name, table, columns)
    rows = records(frame)
    entry = rdbms_routing.find(engine.dialect.name)
    parameters = getattr(entry, "upsert_parameters", None)
    if parameters is not None and table.primary_key.columns:
        rows = parameters(columns, rows)
    with engine.begin() as connection:
        connection.execute(statement, rows)
    return len(frame)


def upsert_statement(dialect: str, table, columns: list[str], source=None):
    """An insert into ``table`` that updates the rows whose primary key exists.

    The rows are bound parameters, or the ones of the table ``source``.
    """
    from sqlalchemy import insert, select

    if not table.primary_key.columns:
        statement = insert(table)
        if source is None:
            return statement
        rows = select(*(source.c[column] for column in columns))
        return statement.from_select(columns, rows)
    upsert = getattr(rdbms_routing.find(dialect), "upsert_statement", None)
    if upsert is None:
        raise NotImplementedError(f"Upsert into {dialect} is not supported")
    return upsert(table, columns, source)
