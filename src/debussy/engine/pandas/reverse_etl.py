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
   by the table's primary key, with bound parameters:

   ==========  ===========================================
   database    statement
   ==========  ===========================================
   mysql       ``INSERT ... ON DUPLICATE KEY UPDATE``
   postgresql  ``INSERT ... ON CONFLICT (<key>) DO UPDATE``
   sqlite      ``INSERT ... ON CONFLICT (<key>) DO UPDATE``
   mssql       ``MERGE ... WHEN MATCHED THEN UPDATE ...``
   ==========  ===========================================

   Each batch is committed on its own, so memory holds one batch whatever
   the table's size. A failed run leaves the batches already committed; a
   rerun upserts them again. A table without a primary key gets plain
   inserts, so a rerun can duplicate its rows. A table that does not exist
   is created from the first batch's columns (pandas ``to_sql``), without a
   key.

   SQLite has no schemas: ``<schema>.<table>`` writes to the file
   ``<schema>.db`` next to the connection's database file, attached under the
   schema's name (``sqlite_attach``), and created on first use.

The database type comes from the connection: its ``url``, else its ``type``
(Airflow's ``conn_type``), else ``rdbms_type``. Drivers are the ones of the
pandas RDBMS ingestion (``debussy.engine.pandas.rdbms.DEFAULT_DRIVERS``).
"""

import io
import logging
import os
import tempfile
from collections.abc import Iterable, Iterator
from typing import Any

from debussy.connections import resolve_connection
from debussy.engine.pandas.rdbms import connection_url
from debussy.routing.storage import download_file, list_files

log = logging.getLogger(__name__)

#: Rows read and written at a time, unless the pipeline sets ``batch_size``.
DEFAULT_BATCH_SIZE = 50_000

#: Connection types (Airflow's names included) -> database type.
_TYPES = {
    "mysql": "mysql",
    "mariadb": "mysql",
    "postgresql": "postgresql",
    "postgres": "postgresql",
    "sqlite": "sqlite",
    "mssql": "mssql",
    "sqlserver": "mssql",
}


def storage_to_rdbms(
    storage_file_uri: str,
    table_name: str,
    connection: str,
    rdbms_type: str = "mysql",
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
    """The database type of the connection ``settings``."""
    if settings.get("url"):
        from sqlalchemy.engine import make_url

        name = make_url(settings["url"]).get_backend_name()
    else:
        name = settings.get("type") or default
    try:
        return _TYPES[name.lower()]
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


def sqlite_attach(engine, schema: str) -> str:
    """Attach ``<schema>.db`` next to the engine's database file.

    It is attached under the name ``schema`` on every connection of ``engine``: SQLite's
    stand-in for a schema. Returns the attached file's path.
    """
    from pathlib import Path

    from sqlalchemy import event

    database = engine.url.database
    if not database or database == ":memory:":
        raise ValueError(
            f"SQLite schema {schema!r} needs a database file: an in-memory "
            "database has no folder to put it in"
        )
    if not schema.replace("_", "").isalnum():
        raise ValueError(f"SQLite schema names are letters, digits and _: {schema!r}")
    path = str(Path(database).expanduser().resolve().parent / f"{schema}.db")

    @event.listens_for(engine, "connect")
    def _attach(dbapi_connection, _record):
        dbapi_connection.execute(f'ATTACH DATABASE ? AS "{schema}"', (path,))

    return path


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
    if engine.dialect.name == "sqlite" and schema:
        sqlite_attach(engine, schema)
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
    from sqlalchemy import MetaData, Table
    from sqlalchemy.exc import NoSuchTableError

    try:
        return Table(table_name, MetaData(), schema=schema, autoload_with=engine)
    except NoSuchTableError:
        return None


def _upsert_frame(engine, table, table_name: str, frame) -> int:
    unknown = set(frame.columns) - set(table.columns.keys())
    if unknown:
        raise ValueError(f"Columns {sorted(unknown)} are not in table {table_name}")
    columns = list(frame.columns)
    statement = upsert_statement(engine.dialect.name, table, columns)
    rows = records(frame)
    if engine.dialect.name == "mssql" and table.primary_key.columns:
        rows = merge_parameters(columns, rows)
    with engine.begin() as connection:
        connection.execute(statement, rows)
    return len(frame)


def upsert_statement(dialect: str, table, columns: list[str]):
    """An insert into ``table`` that updates the rows whose primary key exists."""
    from sqlalchemy import insert

    keys = [column.name for column in table.primary_key.columns]
    updated = [column for column in columns if column not in keys]
    if not keys:
        return insert(table)
    if dialect in ("mysql", "mariadb"):
        from sqlalchemy.dialects.mysql import insert as mysql_insert

        statement = mysql_insert(table)
        # With nothing to update, set the key to itself: the row is kept.
        updates = {c: statement.inserted[c] for c in updated or keys[:1]}
        return statement.on_duplicate_key_update(updates)
    if dialect in ("postgresql", "sqlite"):
        if dialect == "postgresql":
            from sqlalchemy.dialects.postgresql import insert as dialect_insert
        else:
            from sqlalchemy.dialects.sqlite import insert as dialect_insert

        statement = dialect_insert(table)
        if not updated:
            return statement.on_conflict_do_nothing(index_elements=keys)
        return statement.on_conflict_do_update(
            index_elements=keys, set_={c: statement.excluded[c] for c in updated}
        )
    if dialect == "mssql":
        return merge_statement(table, columns, keys)
    raise NotImplementedError(f"Upsert into {dialect} is not supported")


def merge_statement(table, columns: list[str], keys: list[str]):
    """A SQL Server ``MERGE`` into ``table`` by its primary key ``keys``.

    It has one bound parameter per column, ``p0``, ``p1``... in the order of ``columns``
    (``merge_parameters`` builds them). SQLAlchemy has no MERGE construct, so the
    statement is text with quoted identifiers.
    """
    from sqlalchemy import text
    from sqlalchemy.dialects import mssql

    preparer = mssql.dialect().identifier_preparer
    quoted = [preparer.quote(column) for column in columns]
    source = ", ".join(quoted)
    values = ", ".join(f":p{index}" for index in range(len(columns)))
    match = " AND ".join(
        f"target.{preparer.quote(key)} = source.{preparer.quote(key)}" for key in keys
    )
    sql = (
        f"MERGE INTO {preparer.format_table(table)} WITH (HOLDLOCK) AS target "
        f"USING (VALUES ({values})) AS source ({source}) ON {match}"
    )
    updated = [preparer.quote(c) for c in columns if c not in keys]
    if updated:
        sets = ", ".join(f"target.{c} = source.{c}" for c in updated)
        sql += f" WHEN MATCHED THEN UPDATE SET {sets}"
    inserted = ", ".join(f"source.{c}" for c in quoted)
    sql += f" WHEN NOT MATCHED THEN INSERT ({source}) VALUES ({inserted});"
    return text(sql)


def merge_parameters(columns: list[str], rows: list[dict]) -> list[dict]:
    """The ``rows`` as the parameters of ``merge_statement``."""
    return [
        {f"p{index}": row[column] for index, column in enumerate(columns)}
        for row in rows
    ]
