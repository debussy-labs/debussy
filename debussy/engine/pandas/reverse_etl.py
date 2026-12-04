"""Load a file from storage into a relational database table with pandas.

``storage_to_rdbms`` is the last step of the reverse ETL to a database: a plain
function, so it runs as a task action on any orchestrator. It:

1. Reads the CSV file at ``storage_file_uri``: a ``gs://`` URI (with the
   credentials of ``gcp_conn_id``) or a local path, and ``gs://`` maps to the
   storage root when one is set (``debussy.provider.storage``). Empty fields
   are NULL, which is how BigQuery exports NULL to CSV.
2. Finds the destination from ``connection`` (``debussy.provider.connections``:
   a secret URI, an Airflow connection id inside Airflow, or
   ``DEBUSSY__CONNECTION__<ID>`` elsewhere).
3. Upserts the rows into ``table_name`` (``<schema>.<table>`` or ``<table>``)
   by the table's primary key, with bound parameters:

   ==========  ===========================================
   database    statement
   ==========  ===========================================
   mysql       ``INSERT ... ON DUPLICATE KEY UPDATE``
   postgresql  ``INSERT ... ON CONFLICT (<key>) DO UPDATE``
   sqlite      ``INSERT ... ON CONFLICT (<key>) DO UPDATE``
   ==========  ===========================================

   A table without a primary key gets plain inserts. A table that does not
   exist is created from the file's columns (pandas ``to_sql``), without a key.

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
}


def storage_to_rdbms(
    storage_file_uri: str,
    table_name: str,
    connection: str,
    rdbms_type: str = "mysql",
    gcp_conn_id: str | None = None,
    field_delimiter: str = ",",
) -> dict[str, Any]:
    """Upsert the CSV file at ``storage_file_uri`` into ``table_name``. Returns
    the number of rows and the table."""
    settings = resolve_connection(connection, gcp_conn_id=gcp_conn_id)
    db_type = database_type(settings, rdbms_type)
    frame = read_csv(read_file(storage_file_uri, conn_id=gcp_conn_id), field_delimiter)
    schema, _, table = table_name.rpartition(".")
    url = connection_url(db_type, settings, settings.get("database") or schema)
    rows = upsert(url, schema or None, table, frame)
    log.info("loaded rows=%d into %s", rows, table_name)
    return {"rows": rows, "table": table_name}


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


def upsert(url, schema: str | None, table_name: str, frame) -> int:
    """Upsert ``frame`` into the table. Returns the number of rows written."""
    from sqlalchemy import MetaData, Table, create_engine
    from sqlalchemy.exc import NoSuchTableError

    if frame.empty:
        log.info("No rows to load into %s", table_name)
        return 0
    engine = create_engine(url)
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
        statement = upsert_statement(engine.dialect.name, table, list(frame.columns))
        with engine.begin() as connection:
            connection.execute(statement, records(frame))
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
    raise NotImplementedError(f"Upsert into {dialect} is not supported")
