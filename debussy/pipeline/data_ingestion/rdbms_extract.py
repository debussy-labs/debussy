"""Extract a relational database query to Parquet with pandas.

This is the ``pandas`` extraction engine of the RDBMS ingestion: a plain
function, so it runs as a task action on any backend. It does what the
Dataproc PySpark script does (``examples/scripts/pyspark/jdbc-to-gcs``):

1. Reads the source connection from ``secret_uri``.
2. Runs the extraction query with SQLAlchemy and pandas.
3. Adds ``_hash_key``, the MD5 of the row's non-null values concatenated as
   text (Spark's ``md5(concat_ws('', *columns))``).
4. Replaces the files under ``output_uri`` with one Parquet file.

``secret_uri`` names a JSON object, in one of these places:

* ``projects/<project>/secrets/<name>``: a Secret Manager secret; its latest
  version is read.
* ``env:<VARIABLE>``: an environment variable.
* ``file:<path>``: a file.

The object has either ``url``, a SQLAlchemy URL, or the parts of one:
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

``output_uri`` is a ``gs://`` URI or a local directory. Writing to Cloud
Storage uses the credentials of ``gcp_conn_id``, as the local Google Cloud
actions do (``debussy.backends.local.gcp``).

The query result is read into memory at once.
"""

import hashlib
import io
import json
import logging
import os
import shutil
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

PARQUET_FILE_NAME = "part-00000.parquet"
HASH_KEY_COLUMN = "_hash_key"
SECRET_MANAGER_PREFIX = "projects/"

DEFAULT_DRIVERS = {
    "mysql": "mysql+pymysql",
    "postgresql": "postgresql+psycopg",
    "mssql": "mssql+pymssql",
    "sqlite": "sqlite",
}


def rdbms_to_parquet(
    source_type: str,
    secret_uri: str,
    database: str,
    query: str,
    output_uri: str,
    gcp_conn_id: str | None = None,
) -> dict[str, Any]:
    """Extract ``query`` to Parquet under ``output_uri``. Returns the number of
    rows and the file written."""
    connection = read_secret(secret_uri, gcp_conn_id=gcp_conn_id)
    url = connection_url(source_type, connection, database)
    frame = read_query(url, query)
    frame = with_hash_key(frame)
    path = write_parquet(frame, output_uri, gcp_conn_id=gcp_conn_id)
    log.info("extracted rows=%d to=%s", len(frame), path)
    return {"rows": len(frame), "path": path}


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------
def read_secret(secret_uri: str, gcp_conn_id: str | None = None) -> dict:
    """The JSON object ``secret_uri`` names."""
    if secret_uri.startswith("env:"):
        variable = secret_uri[len("env:") :]
        raw = os.environ.get(variable)
        if raw is None:
            raise ValueError(f"Environment variable {variable} is not set")
    elif secret_uri.startswith("file:"):
        raw = Path(os.path.expanduser(secret_uri[len("file:") :])).read_text(
            encoding="utf-8"
        )
    elif secret_uri.startswith(SECRET_MANAGER_PREFIX):
        raw = _read_secret_manager(secret_uri, gcp_conn_id)
    else:
        raise ValueError(
            f"Unsupported secret {secret_uri!r}: expected "
            "projects/<project>/secrets/<name>, env:<VARIABLE> or file:<path>"
        )
    try:
        data = json.loads(raw)
    except ValueError:
        raise ValueError(f"Secret {secret_uri!r} is not JSON") from None
    if not isinstance(data, dict):
        raise ValueError(f"Secret {secret_uri!r} must be a JSON object")
    return data


def _read_secret_manager(secret_uri: str, gcp_conn_id: str | None) -> str:
    from google.cloud import secretmanager

    from debussy.backends.local.gcp import credentials, gcp_settings

    creds, _ = credentials(gcp_settings(gcp_conn_id))
    name = secret_uri if "/versions/" in secret_uri else f"{secret_uri}/versions/latest"
    client = secretmanager.SecretManagerServiceClient(credentials=creds)
    response = client.access_secret_version(name=name)
    return response.payload.data.decode("utf-8")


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


def read_query(url, query: str):
    """The result of ``query`` as a DataFrame."""
    import pandas as pd
    from sqlalchemy import create_engine, text

    engine = create_engine(url)
    try:
        with engine.connect() as connection:
            return pd.read_sql_query(text(query), connection)
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# Transform and write
# ---------------------------------------------------------------------------
def with_hash_key(frame):
    """``frame`` with ``_hash_key``: the MD5 hex digest of each row's non-null
    values, as text, concatenated in column order."""
    columns = [column for column in frame.columns if column != HASH_KEY_COLUMN]
    if columns:
        text = frame[columns[0]].astype("string").fillna("")
        for column in columns[1:]:
            text = text + frame[column].astype("string").fillna("")
        keys = [hashlib.md5(value.encode("utf-8")).hexdigest() for value in text]
    else:
        keys = [hashlib.md5(b"").hexdigest()] * len(frame)
    return frame.assign(**{HASH_KEY_COLUMN: keys})


def write_parquet(frame, output_uri: str, gcp_conn_id: str | None = None) -> str:
    """Replace the files under ``output_uri`` with ``frame`` as one Parquet
    file. Returns the file's path."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pa.Table.from_pandas(frame, preserve_index=False)
    output_uri = output_uri.strip().rstrip("/")
    if output_uri.startswith("gs://"):
        buffer = io.BytesIO()
        pq.write_table(table, buffer)
        return _upload(buffer.getvalue(), output_uri, gcp_conn_id)
    if "://" in output_uri and not output_uri.startswith("file://"):
        raise ValueError(f"Unsupported output {output_uri!r}: use gs:// or a path")
    directory = Path(
        output_uri[len("file://") :] if output_uri.startswith("file://") else output_uri
    )
    if directory.exists():
        shutil.rmtree(directory)
    directory.mkdir(parents=True)
    path = directory / PARQUET_FILE_NAME
    pq.write_table(table, path)
    return str(path)


def _upload(data: bytes, output_uri: str, gcp_conn_id: str | None) -> str:
    from google.cloud import storage

    from debussy.backends.local.gcp import credentials, gcp_settings

    bucket_name, _, prefix = output_uri[len("gs://") :].partition("/")
    creds, project = credentials(gcp_settings(gcp_conn_id))
    client = storage.Client(project=project, credentials=creds)
    bucket = client.bucket(bucket_name)
    for blob in client.list_blobs(bucket, prefix=f"{prefix}/" if prefix else None):
        blob.delete()
    name = f"{prefix}/{PARQUET_FILE_NAME}" if prefix else PARQUET_FILE_NAME
    bucket.blob(name).upload_from_string(data, content_type="application/octet-stream")
    return f"gs://{bucket_name}/{name}"
