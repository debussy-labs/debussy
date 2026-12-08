"""Load a file from storage into a relational database table with pandas.

``storage_to_rdbms`` is the local implementation of the ``storage.to_rdbms``
action, the last step of the reverse ETL to a database (on Airflow it is
``StorageToRdbmsOperator``, which reads files with ``read_frame`` too). It:

1. Reads the file at ``storage_file_uri``, Parquet or CSV (``file_format``): a
   ``gs://`` URI (with the credentials of ``gcp_conn_id``) or a local path, and
   ``gs://`` maps to the storage root when one is set
   (``debussy.provider.storage``). Parquet keeps the column types and NULLs.
   In a CSV file empty fields are NULL, which is how BigQuery exports NULL,
   and BigQuery timestamps (``... UTC``) become datetimes.
2. Finds the destination from ``connection`` (``debussy.provider.connections``:
   a secret URI or ``DEBUSSY__CONNECTION__<ID>``).
3. Upserts the rows into ``table_name`` (``<schema>.<table>`` or ``<table>``)
   by the table's primary key, with bound parameters:

   ==========  ===========================================
   database    statement
   ==========  ===========================================
   mysql       ``INSERT ... ON DUPLICATE KEY UPDATE``
   postgresql  ``INSERT ... ON CONFLICT (<key>) DO UPDATE``
   sqlite      ``INSERT ... ON CONFLICT (<key>) DO UPDATE``
   mssql       ``MERGE ... WHEN MATCHED THEN UPDATE ...``
   ==========  ===========================================

   A table without a primary key gets plain inserts. A table that does not
   exist is created from the file's columns (pandas ``to_sql``), without a key.

   SQLite has no schemas: ``<schema>.<table>`` writes to the file
   ``<schema>.db`` next to the connection's database file, attached under the
   schema's name (``sqlite_attach``), and created on first use.

The database type comes from the connection: its ``url``, else its ``type``
(Airflow's ``conn_type``), else ``rdbms_type``. Drivers are the ones of the
pandas RDBMS ingestion (``debussy.engine.pandas.rdbms.DEFAULT_DRIVERS``).

The file is read into memory at once.
"""

import io
import logging
from typing import Any

from debussy.engine.pandas.rdbms import connection_url
from debussy.provider.connections import resolve_connection
from debussy.provider.storage import read_file

log = logging.getLogger(__name__)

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
    gcp_conn_id: str | None = None,
    field_delimiter: str = ",",
    file_format: str = "csv",
) -> dict[str, Any]:
    """Upsert the file at ``storage_file_uri`` into ``table_name``. Returns
    the number of rows and the table."""
    settings = resolve_connection(connection, gcp_conn_id=gcp_conn_id)
    data = read_file(storage_file_uri, conn_id=gcp_conn_id)
    frame = read_frame(data, file_format, field_delimiter)
    rows = upsert_frame(settings, table_name, frame, rdbms_type)
    log.info("loaded rows=%d into %s", rows, table_name)
    return {"rows": rows, "table": table_name}


def upsert_frame(settings: dict, table_name: str, frame, rdbms_type: str) -> int:
    """Upsert ``frame`` into ``table_name`` (``<schema>.<table>`` or
    ``<table>``) of the database the connection ``settings`` describe.
    Returns the number of rows written."""
    db_type = database_type(settings, rdbms_type)
    schema, _, table = table_name.rpartition(".")
    url = connection_url(db_type, settings, settings.get("database") or schema)
    return upsert(url, schema or None, table, frame)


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
    file_format = file_format.lower()
    if file_format == "csv":
        return read_csv(data, field_delimiter)
    if file_format == "parquet":
        return read_parquet(data)
    raise ValueError(f"Unsupported file format {file_format!r}: use csv or parquet")


def read_parquet(data: bytes):
    """The Parquet ``data`` as a DataFrame, with time zone aware timestamps in
    UTC without a time zone, as ``read_csv`` returns them."""
    import pandas as pd

    frame = pd.read_parquet(io.BytesIO(data))
    for name in frame.columns:
        if isinstance(frame[name].dtype, pd.DatetimeTZDtype):
            frame[name] = frame[name].dt.tz_convert("UTC").dt.tz_localize(None)
    return frame


def read_csv(data: bytes, field_delimiter: str = ","):
    """The CSV ``data`` as a DataFrame. Only empty fields are NULL, and text
    columns whose values are all BigQuery timestamps become datetimes in UTC
    without a time zone, which every database accepts."""
    import pandas as pd
    from pandas.api.types import is_object_dtype, is_string_dtype

    frame = pd.read_csv(
        io.BytesIO(data),
        encoding="utf-8",
        delimiter=field_delimiter,
        low_memory=False,
        keep_default_na=False,
        na_values=[""],
    )
    for name in frame.columns:
        column = frame[name]
        values = column.dropna()
        if values.empty or not (
            is_object_dtype(column.dtype) or is_string_dtype(column.dtype)
        ):
            continue
        if values.astype(str).str.fullmatch(BIGQUERY_TIMESTAMP).all():
            stamps = pd.to_datetime(column.str.removesuffix(" UTC"), utc=True)
            frame[name] = stamps.dt.tz_localize(None)
    return frame


def records(frame) -> list[dict]:
    """The rows of ``frame`` as dicts of Python values (``datetime`` for
    timestamps), with None for NULL."""
    rows = frame.astype(object).where(frame.notna(), None).to_dict("records")
    return [
        {
            k: v.to_pydatetime() if hasattr(v, "to_pydatetime") else v
            for k, v in row.items()
        }
        for row in rows
    ]


def sqlite_attach(engine, schema: str) -> str:
    """Attach ``<schema>.db``, next to the engine's database file, under the
    name ``schema`` on every connection of ``engine``: SQLite's stand-in for a
    schema. Returns the attached file's path."""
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
    from sqlalchemy import MetaData, Table, create_engine
    from sqlalchemy.exc import NoSuchTableError

    if frame.empty:
        log.info("No rows to load into %s", table_name)
        return 0
    engine = create_engine(url)
    if engine.dialect.name == "sqlite" and schema:
        sqlite_attach(engine, schema)
    try:
        try:
            table = Table(table_name, MetaData(), schema=schema, autoload_with=engine)
        except NoSuchTableError:
            log.info("Creating table %s", table_name)
            with engine.begin() as connection:
                frame.to_sql(
                    table_name, connection, schema=schema, index=False, method="multi"
                )
            return len(frame)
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
    finally:
        engine.dispose()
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
    """A SQL Server ``MERGE`` into ``table`` by its primary key ``keys``, with
    one bound parameter per column, ``p0``, ``p1``... in the order of
    ``columns`` (``merge_parameters`` builds them). SQLAlchemy has no MERGE
    construct, so the statement is text with quoted identifiers."""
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
