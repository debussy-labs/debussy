"""Extract a relational database query to a storage file with pandas.

``rdbms_to_storage`` is the local implementation of the ``rdbms.to_storage``
action, the ``pandas`` extraction engine of the RDBMS ingestion (on Airflow it
is ``RdbmsToStorageOperator``, which reads with the source's Airflow hook and
shares the hash key, casts and file formats of this module). It does what
the Spark engine's job does (``debussy.engine.spark.rdbms_to_storage``):

1. Reads the source connection ``connection``.
2. Runs the extraction query with SQLAlchemy and pandas.
3. Adds ``_hash_key``, the MD5 of the row's non-null values concatenated as
   text (Spark's ``md5(concat_ws('', *columns))``).
4. Casts the columns named in ``column_types`` to the types of the destination
   table (see below).
5. Replaces the files under ``output_uri`` with one file in ``file_format``.

``file_format`` names an entry of ``FILE_FORMATS``: the file name and the
function that serializes the frame. Only ``parquet`` exists today, because the
raw vault is Parquet everywhere (the BigQuery load job, the external tables and
the Dataproc script). Another format (Avro, Delta Lake...) is a new entry here
plus the matching readers downstream.

``connection`` is the pipeline's ``source_connection``: a secret URI
(``env:<VARIABLE>``, ``file:<path>`` or a Secret Manager secret) or a
connection id (``DEBUSSY__CONNECTION__<ID>``), see
``debussy.provider.connections``. It names a JSON object with either ``url``,
a SQLAlchemy URL, or the parts of one:
``host``, ``port``, ``user``, ``password``, and optionally ``database``
(defaults to the pipeline's ``source_name``) and ``driver``. The default
drivers are pure Python packages, installed with the database's extra:

=============  =====================  =========================
source_type    driver                 extra
=============  =====================  =========================
mysql          ``mysql+pymysql``      ``debussy[mysql]``
postgresql     ``postgresql+psycopg`` ``debussy[postgresql]``
mssql          ``mssql+pymssql``      ``debussy[mssql]``
sqlite         ``sqlite``             none
=============  =====================  =========================

For SQLite, ``{"url": "sqlite:///path/to/file.db"}`` or ``{"path": ...}``.

Ingres (``ingres``: Ingres, Actian X, Vector, the Actian Data Platform) is
read without SQLAlchemy, through a DB-API connection over ODBC or JDBC
(``debussy.provider.platform.actian.connection``, which documents its keys; extras
``actian`` and ``actian-jdbc``). ``DBAPI_SOURCES`` lists such sources.

``output_uri`` is a ``gs://`` URI or a local directory
(``debussy.provider.routing.storage``). Writing to Cloud Storage uses the credentials
of ``storage_conn_id`` (``debussy.provider.cloud.gcp.credentials``).

``column_types`` maps column names to the types of the raw table definition, in
ISO SQL (``type_system="iso"``). The Parquet file must carry
the types the table expects, and some sources return them as text: SQLite
returns dates and timestamps as strings, for instance. The cast is applied after
``_hash_key``, which is computed from the values as the source returned them.
Naive timestamps are taken as UTC.

The query result is read into memory at once.
"""

import datetime as dt
import hashlib
import io
import logging
import re
import warnings
from typing import Any

from debussy.core.contracts import types
from debussy.engine.casts import arrow_type as arrow_type_of
from debussy.provider.connections import read_only, resolve_connection
from debussy.provider.routing.storage import replace_directory

log = logging.getLogger(__name__)

PARQUET_FILE_NAME = "part-00000.parquet"
DEFAULT_FILE_FORMAT = "parquet"
HASH_KEY_COLUMN = "_hash_key"

#: Sources read with a DB-API reader of their own instead of SQLAlchemy:
#: source type -> ``"module:function"`` taking (settings, database, query).
DBAPI_SOURCES = {"ingres": "debussy.provider.platform.actian.connection:read_query"}

DEFAULT_DRIVERS = {
    "mysql": "mysql+pymysql",
    "postgresql": "postgresql+psycopg",
    "mssql": "mssql+pymssql",
    "sqlite": "sqlite",
}


def rdbms_to_storage(
    source_type: str,
    connection: str,
    database: str,
    query: str,
    output_uri: str,
    storage_conn_id: str | None = None,
    column_types: dict[str, str] | None = None,
    file_format: str = DEFAULT_FILE_FORMAT,
    type_system: str | None = None,
) -> dict[str, Any]:
    """Extract ``query`` to one ``file_format`` file under ``output_uri``.

    Returns the number of rows and the file written.
    """
    file_name, serialize = file_writer(file_format)
    settings = resolve_connection(connection, storage_conn_id=storage_conn_id)
    frame = prepare_frame(
        read_frame(source_type, settings, database, query), column_types, type_system
    )
    path = replace_directory(
        output_uri, file_name, serialize(frame), conn_id=storage_conn_id
    )
    log.info("extracted rows=%d to=%s", len(frame), path)
    return {"rows": len(frame), "path": path}


def prepare_frame(
    frame,
    column_types: dict[str, str] | None = None,
    type_system: str | None = types.ISO,
):
    """The query result ``frame`` as it is written.

    It has ``_hash_key``, then the columns of ``column_types`` cast.
    """
    return cast_columns(with_hash_key(frame), column_types or {}, type_system)


def read_frame(source_type: str, settings: dict, database: str, query: str):
    """The result of ``query`` on the source ``settings`` describe.

    It is read with its DB-API reader (``DBAPI_SOURCES``), else with SQLAlchemy.
    """
    reader = DBAPI_SOURCES.get(source_type.lower())
    if reader is not None:
        from importlib import import_module

        module, _, function = reader.partition(":")
        return getattr(import_module(module), function)(settings, database, query)
    return read_query(
        connection_url(source_type, settings, database),
        query,
        read_only=read_only(settings),
    )


def connection_url(source_type: str, connection: dict, database: str):
    """The SQLAlchemy URL of ``connection``."""
    from sqlalchemy.engine import URL, make_url

    if connection.get("url"):
        return make_url(connection["url"])
    source_type = source_type.lower()
    driver = connection.get("driver") or DEFAULT_DRIVERS.get(source_type)
    if driver is None:
        raise ValueError(
            f"No default driver for source_type {source_type!r}; "
            "set driver or url in the secret"
        )
    if source_type == "sqlite":
        return URL.create(driver, database=connection.get("path") or database)
    port = connection.get("port")
    return URL.create(
        driver,
        username=connection.get("user"),
        password=connection.get("password"),
        host=connection.get("host"),
        port=int(port) if port not in (None, "") else None,
        database=connection.get("database") or database,
    )


#: SQL that makes the session's transaction read-only, by SQLAlchemy dialect.
#: It runs before the query, as the first statement of the transaction. SQL
#: Server has no equivalent: grant the user only ``SELECT``.
READ_ONLY_SESSION = {
    "postgresql": "SET TRANSACTION READ ONLY",
    "mysql": "SET TRANSACTION READ ONLY",
    "mariadb": "SET TRANSACTION READ ONLY",
    "sqlite": "PRAGMA query_only = ON",
}


def make_read_only(connection) -> bool:
    """Make the SQLAlchemy ``connection``'s session read-only, when its dialect can.

    Returns whether it did.
    """
    statement = READ_ONLY_SESSION.get(connection.dialect.name)
    if statement is None:
        log.warning(
            "The %s dialect has no read-only session: the extraction query can "
            "write if the database user can. Grant the user only SELECT.",
            connection.dialect.name,
        )
        return False
    connection.exec_driver_sql(statement)
    return True


def read_query(url, query: str, read_only: bool = True):
    """The result of ``query`` as a DataFrame with Arrow types.

    So integer columns with nulls stay integers (in the hash key and in Parquet).

    The session is read-only (``make_read_only``), so a statement that writes
    fails instead of changing the source. ``read_only=False`` (``read_only:
    false`` in the connection) turns that off, with a warning on every run.
    """
    from sqlalchemy import create_engine, text

    engine = create_engine(url)
    try:
        with engine.connect() as connection:
            if read_only:
                make_read_only(connection)
            else:
                log.warning(
                    "read_only is off: the extraction query runs in a session "
                    "that can write to the source"
                )
            result = connection.execute(text(query))
            return to_frame(list(result.keys()), result.fetchall())
    finally:
        engine.dispose()


def read_connection(connection, query: str):
    """The result of ``query`` on a DB-API ``connection``, as ``read_query`` reads it.

    The caller closes the connection.
    """
    cursor = connection.cursor()
    try:
        cursor.execute(query)
        return to_frame([column[0] for column in cursor.description], cursor.fetchall())
    finally:
        cursor.close()


#: What the drivers return for a binary value.
_BINARY = (bytes, bytearray, memoryview)


class _Rows:
    """Fetched rows, as the connection and the cursor pandas reads a query from."""

    def __init__(self, columns, rows):
        self.description = [(column,) for column in columns]
        self.rows = rows

    def cursor(self):
        return self

    def execute(self, query):
        """The rows are already here."""

    def fetchall(self):
        return self.rows

    def close(self):
        """There is nothing to close."""


def to_frame(columns: list[str], rows):
    """The ``rows`` of a query as a DataFrame with Arrow types.

    pandas chooses the types, except for binary columns: it reads them as UTF-8 text,
    which fails on most binary values, so they are set apart as Arrow binary.
    """
    import pandas as pd
    import pyarrow as pa

    rows = [tuple(row) for row in rows]
    binary = {
        position
        for row in rows
        for position, value in enumerate(row)
        if isinstance(value, _BINARY)
    }
    values = {
        position: pa.array([_as_bytes(row[position]) for row in rows], pa.binary())
        for position in binary
    }
    if binary:
        rows = [
            tuple(None if at in binary else value for at, value in enumerate(row))
            for row in rows
        ]
    with warnings.catch_warnings():
        # pandas warns that it does not test connections other than SQLAlchemy's.
        warnings.filterwarnings("ignore", "pandas only supports", UserWarning)
        frame = pd.read_sql_query("", _Rows(columns, rows), dtype_backend="pyarrow")
    for position, array in values.items():
        frame.isetitem(position, pd.arrays.ArrowExtensionArray(array))
    return frame


def _as_bytes(value) -> bytes | None:
    """``value`` of a binary column; SQLite can mix text and numbers in it."""
    import pandas as pd

    if isinstance(value, _BINARY):
        return bytes(value)
    return None if pd.isna(value) else str(value).encode("utf-8")


def _is_binary(column) -> bool:
    """Whether ``column`` is Arrow binary, or the bytes a DB-API reader returned."""
    import pandas as pd
    import pyarrow as pa

    dtype = column.dtype
    if isinstance(dtype, pd.ArrowDtype):
        return pa.types.is_binary(dtype.pyarrow_dtype)
    return dtype.kind == "O" and any(isinstance(value, _BINARY) for value in column)


def _hashed_values(column) -> list[bytes]:
    """The bytes each value of ``column`` adds to the hash key; none for a null."""
    if _is_binary(column):
        return [_as_bytes(value) or b"" for value in column.astype(object)]
    return [value.encode("utf-8") for value in _as_text(column)]


def _as_text(column):
    """A column as text, written as Spark casts values to strings.

    It follows Spark for the common types: integers without a decimal point, booleans in
    lower case, dates and timestamps in ISO format.
    """
    from pandas.api.types import is_bool_dtype

    if is_bool_dtype(column.dtype):
        column = column.map({True: "true", False: "false"}, na_action="ignore")
    return column.astype("string").fillna("")


def with_hash_key(frame):
    """``frame`` with ``_hash_key``, the MD5 hex digest of each row.

    It is the MD5 of each row's non-null values, as text, concatenated in column order,
    like ``md5(concat_ws('', *columns))`` in the PySpark script. A binary value adds
    its bytes as they are. Floats in scientific
    notation and fractional seconds may be written differently from Spark.
    """
    columns = [column for column in frame.columns if column != HASH_KEY_COLUMN]
    if columns:
        rows = zip(*(_hashed_values(frame[column]) for column in columns), strict=True)
    else:
        rows = [()] * len(frame)
    keys = [
        # not for security: it matches Spark's md5
        hashlib.md5(b"".join(row), usedforsecurity=False).hexdigest()
        for row in rows
    ]
    return frame.assign(**{HASH_KEY_COLUMN: keys})


def cast_columns(
    frame, column_types: dict[str, str], type_system: str | None = types.ISO
):
    """``frame`` with the columns of ``column_types`` cast to Arrow types.

    The Arrow types are those of their ISO types (``debussy.engine.casts``). A value
    the type cannot hold exactly, such as a decimal with more places than its scale, is
    an error; a floating point number is rounded to the scale. Columns that are not in
    ``frame`` are ignored.
    """
    import pandas as pd
    import pyarrow as pa

    casts = {}
    for name, text in types.iso_types(column_types, type_system).items():
        arrow_type = arrow_type_of(text)
        if arrow_type is None or name not in frame.columns:
            continue
        column = frame[name]
        if pa.types.is_timestamp(arrow_type) or pa.types.is_date(arrow_type):
            if pa.types.is_timestamp(arrow_type) and column.dtype.kind != "M":
                column = column.map(_on_the_epoch, na_action="ignore")
            # strings and other types become timestamps first, as UTC when
            # they carry no time zone
            is_utc = pa.types.is_timestamp(arrow_type) and arrow_type.tz is not None
            column = pd.to_datetime(column.astype(object), utc=is_utc)
        elif pa.types.is_time(arrow_type):
            column = column.astype(object).map(_time_of_day, na_action="ignore")
        try:
            casts[name] = column.astype(pd.ArrowDtype(arrow_type))
        except pa.ArrowInvalid as error:
            raise ValueError(
                f"Column {name}: a value does not fit in {text}: {error}"
            ) from error
    return frame.assign(**casts) if casts else frame


#: A time of day as text: ``09:30``, ``09:30:15.5``.
_TIME_TEXT = re.compile(r"\d{1,2}:\d{2}(:\d{2}(\.\d+)?)?")


def _on_the_epoch(value):
    """A time of day as a timestamp of 1970-01-01, as Spark reads one over JDBC."""
    if isinstance(value, str) and _TIME_TEXT.fullmatch(value):
        return f"1970-01-01 {value}"
    if isinstance(value, dt.time | dt.timedelta):
        return dt.datetime.combine(dt.date(1970, 1, 1), _time_of_day(value))
    return value


def _time_of_day(value):
    """``value`` as a time: MySQL's driver returns a ``TIME`` as a duration."""
    if not isinstance(value, dt.timedelta):
        return value
    if not dt.timedelta() <= value < dt.timedelta(days=1):
        raise ValueError(f"{value} is not a time of day")
    return (dt.datetime.min + value).time()


def to_parquet(frame) -> bytes:
    """``frame`` as the bytes of a Parquet file."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), buffer)
    return buffer.getvalue()


#: The file each format is written to and the function that serializes a frame.
FILE_FORMATS = {"parquet": (PARQUET_FILE_NAME, to_parquet)}


def file_writer(file_format: str):
    """The file name and the serializer of ``file_format``."""
    try:
        return FILE_FORMATS[(file_format or DEFAULT_FILE_FORMAT).lower()]
    except KeyError:
        raise ValueError(
            f"Unsupported file format {file_format!r}; "
            f"supported: {', '.join(sorted(FILE_FORMATS))}"
        ) from None
