"""Debussy's own operators, built on the Airflow providers' hooks, for the
steps no provider operator covers:

* ``RdbmsToStorageOperator``: the RDBMS ingestion with pandas, from a
  database to a storage file in the action's ``file_format`` (``parquet``
  by default).
* ``StorageToRdbmsOperator``: the reverse ETL's load into a database.
* ``StorageToStorageOperator``: a copy between any two storages (Cloud
  Storage, S3, Azure Blob Storage, Azure Data Lake Storage Gen2, SFTP, a local
  path), for the pairs without a provider transfer operator.
* ``StageCredentialsOperator`` and ``DeleteCredentialsOperator``: a
  connection written for a job that runs elsewhere, and its removal
  (``debussy.provider.staged_credentials``).

The other reverse ETL steps use the providers' operators directly
(``operator_actions``). The storage hooks come from the Airflow side of each
provider (``debussy.orchestrator.airflow.storages``), so this module holds no
cloud-specific code.
"""

import json
import os
import tempfile
from contextlib import contextmanager
from urllib.parse import urlsplit
from uuid import uuid4

from airflow.sdk import BaseHook, BaseOperator

from debussy.orchestrator.airflow import storages


class StorageToStorageOperator(BaseOperator):
    """Copy a file between two storages with the providers' hooks: download
    it with the source's hook to a temporary folder, then upload it with the
    destination's.

    ``source_type`` and ``destination_type`` are ``gcs`` (``gs://<bucket>/<name>``,
    ``GCSHook``), ``s3`` (``s3://<bucket>/<key>``, ``S3Hook``), ``azure_blob``
    (``wasbs://<container>@<account>.blob.core.windows.net/<path>``,
    ``WasbHook``), ``adls`` (``abfss://<file system>@<account>.dfs.core.windows.net/<path>``,
    ``AzureDataLakeStorageV2Hook``), ``sftp`` (a remote path, ``SFTPHook``) or
    ``local`` (a path on the worker). Each needs its Airflow provider. The
    connection ids are the hooks' (``gcp_conn_id``, ``aws_conn_id``...). The
    hooks come from the Airflow side of each provider
    (``debussy.provider.<name>.airflow``, collected by
    ``debussy.orchestrator.airflow.storages``).

    With ``keep_file_name``, ``destination_uri`` is a folder and the file
    keeps the source's name. Returns the destination.
    """

    template_fields = ("source_uri", "destination_uri")

    def __init__(
        self,
        *,
        source_uri: str,
        destination_uri: str,
        destination_type: str,
        source_type: str = "gcs",
        source_conn_id: str | None = None,
        destination_conn_id: str | None = None,
        keep_file_name: bool = False,
        **kwargs,
    ):
        super().__init__(**kwargs)
        storages.operation(source_type, "download")
        storages.operation(destination_type, "upload")
        self.source_uri = source_uri
        self.destination_uri = destination_uri
        self.source_type = source_type
        self.destination_type = destination_type
        self.source_conn_id = source_conn_id
        self.destination_conn_id = destination_conn_id
        self.keep_file_name = keep_file_name

    def execute(self, context):
        download = storages.operation(self.source_type, "download")
        upload = storages.operation(self.destination_type, "upload")
        file_name = os.path.basename(urlsplit(self.source_uri).path.rstrip("/"))
        destination = self.destination_uri
        if self.keep_file_name:
            destination = f"{destination.rstrip('/')}/{file_name}"
        with tempfile.TemporaryDirectory() as folder:
            local_path = os.path.join(folder, file_name or "file")
            self.log.info("Downloading %s", self.source_uri)
            download(self.source_uri, local_path, self.source_conn_id)
            self.log.info("Uploading %s", destination)
            upload(local_path, destination, self.destination_conn_id)
        return destination


#: Airflow connection type -> the provider package with its hook.
PROVIDER_PACKAGES = {
    "mysql": "apache-airflow-providers-mysql",
    "postgres": "apache-airflow-providers-postgres",
    "sqlite": "apache-airflow-providers-sqlite",
    "mssql": "apache-airflow-providers-microsoft-mssql",
}


def _database_hook(conn_id: str, log):
    """The Airflow hook of the connection ``conn_id``, or None, with a
    warning naming the package, when the provider of its type is not
    installed."""
    from airflow.sdk.exceptions import AirflowException

    conn = BaseHook.get_connection(conn_id)
    try:
        return conn.get_hook()
    except AirflowException as error:
        if "Unknown hook type" not in str(error):
            raise
    provider = PROVIDER_PACKAGES.get(conn.conn_type, "the Airflow provider")
    log.warning(
        "No Airflow hook for connection %s (type %s): %s is not installed. "
        "Using SQLAlchemy instead, as in local runs.",
        conn_id,
        conn.conn_type,
        provider,
    )
    return None


def _connection_settings(conn_id: str) -> dict:
    """The Airflow connection ``conn_id`` as the settings the pandas engine
    takes (``debussy.provider.connections``)."""
    conn = BaseHook.get_connection(conn_id)
    settings = {
        "type": conn.conn_type,
        "host": conn.host,
        "port": conn.port,
        "user": conn.login,
        "password": conn.password,
        "database": conn.schema,
    }
    if conn.conn_type == "sqlite":
        # Airflow keeps the SQLite file in the host field.
        settings["path"] = conn.host
    return {k: v for k, v in settings.items() if v not in (None, "")}


#: Database type (``source_type``, reverse ETL database) -> Airflow
#: connection type.
AIRFLOW_CONN_TYPES = {
    "mysql": "mysql",
    "mariadb": "mysql",
    "postgresql": "postgres",
    "postgres": "postgres",
    "mssql": "mssql",
    "sqlserver": "mssql",
    "sqlite": "sqlite",
}


def airflow_connection(source_type: str, settings: dict, database: str) -> dict:
    """The connection ``settings`` (a Debussy secret: ``url``, or ``host``,
    ``port``, ``user``, ``password``, ``database``, ``path``) as an Airflow
    connection in JSON form. The secret's ``type`` wins over ``source_type``,
    and ``database`` is the default database."""
    db_type = settings.get("type") or source_type
    try:
        conn_type = AIRFLOW_CONN_TYPES[db_type.lower()]
    except KeyError:
        raise ValueError(f"Unsupported database type {db_type!r}") from None
    if settings.get("url"):
        from sqlalchemy.engine import make_url

        url = make_url(settings["url"])
        parts = {
            "host": url.host,
            "port": url.port,
            "login": url.username,
            "password": url.password,
            "schema": url.database,
        }
        if conn_type == "sqlite":
            parts = {"host": url.database}
    elif conn_type == "sqlite":
        parts = {"host": settings.get("path") or database}
    else:
        port = settings.get("port")
        parts = {
            "host": settings.get("host"),
            "port": int(port) if port not in (None, "") else None,
            "login": settings.get("user"),
            "password": settings.get("password"),
            "schema": settings.get("database") or database,
        }
    parts = {k: v for k, v in parts.items() if v not in (None, "")}
    return {"conn_type": conn_type, **parts}


@contextmanager
def airflow_conn_id(connection: str, db_type: str, database: str, gcp_conn_id):
    """The Airflow connection id of ``connection``, and its settings when they
    come from a secret.

    ``connection`` is an Airflow connection id (Airflow's secrets backends
    apply), or a secret URI (a Secret Manager secret, ``env:`` or ``file:``,
    read with the credentials of ``gcp_conn_id``). A secret becomes an Airflow
    connection for the duration of the ``with`` block, through an
    ``AIRFLOW_CONN_<ID>`` variable of the task's own process, so the
    provider's hook can use it; nothing is stored in Airflow."""
    from debussy.provider.connections import is_secret_uri
    from debussy.provider.secrets import read_secret

    if not is_secret_uri(connection):
        yield connection, None
        return
    settings = read_secret(connection, conn_id=gcp_conn_id)
    conn_id = f"debussy_{uuid4().hex}"
    variable = f"AIRFLOW_CONN_{conn_id.upper()}"
    os.environ[variable] = json.dumps(airflow_connection(db_type, settings, database))
    try:
        yield conn_id, settings
    finally:
        os.environ.pop(variable, None)


class RdbmsToStorageOperator(BaseOperator):
    """Extract a query to a storage file: the Airflow implementation of the
    ``rdbms.to_storage`` action (the RDBMS ingestion's ``pandas`` engine).

    The source's own Airflow hook (``MySqlHook``, ``PostgresHook``,
    ``MsSqlHook``, ``SqliteHook``: the hook of the connection's type, from its
    provider) runs the query into a DataFrame (``get_df``), and the Google
    provider's ``GCSHook`` (the hook of ``output_uri``'s storage, see
    ``debussy.orchestrator.airflow.storages``) replaces the files under
    ``output_uri`` with one
    file in ``file_format`` (``parquet``). The hash key, the casts to the raw
    table's types and the file formats are the local implementation's
    (``debussy.engine.pandas.rdbms``).

    ``connection`` is the pipeline's ``secret_manager_uri``: a secret URI or
    an Airflow connection id (see ``airflow_conn_id``).

    Without the provider of the source's type (``debussy[airflow-mysql]`` and
    so on), the operator logs a warning and reads with SQLAlchemy and the pure
    Python drivers, as local runs do (``debussy[mysql]``...).
    """

    template_fields = ("query", "output_uri")

    def __init__(
        self,
        *,
        source_type: str,
        connection: str,
        database: str,
        query: str,
        output_uri: str,
        gcp_conn_id: str | None = None,
        column_types: dict[str, str] | None = None,
        file_format: str = "parquet",
        **kwargs,
    ):
        super().__init__(**kwargs)
        from debussy.engine.pandas.rdbms import file_writer

        file_writer(file_format)  # fails at parse time on an unknown format
        self.file_format = file_format
        self.source_type = source_type
        self.connection = connection
        self.database = database
        self.query = query
        self.output_uri = output_uri
        self.gcp_conn_id = gcp_conn_id or "google_cloud_default"
        self.column_types = column_types or {}

    def read(self):
        """The query result as a DataFrame with Arrow types, as the local
        implementation reads it."""
        from debussy.engine.pandas import rdbms

        with airflow_conn_id(
            self.connection, self.source_type, self.database, self.gcp_conn_id
        ) as (conn_id, settings):
            hook = _database_hook(conn_id, self.log)
            if hook is not None:
                return hook.get_df(
                    self.query, df_type="pandas", dtype_backend="pyarrow"
                )
            settings = settings or _connection_settings(conn_id)
            url = rdbms.connection_url(self.source_type, settings, self.database)
            return rdbms.read_query(url, self.query)

    def write(self, file_name: str, data: bytes) -> str:
        """Replace the files under ``output_uri`` with ``data``, as
        ``file_name``."""
        return storages.replace_directory(
            self.output_uri, file_name, data, self.gcp_conn_id, log_=self.log
        )

    def execute(self, context):
        from debussy.engine.pandas.rdbms import file_writer, prepare_frame

        file_name, serialize = file_writer(self.file_format)
        frame = prepare_frame(self.read(), self.column_types)
        path = self.write(file_name, serialize(frame))
        self.log.info("Extracted %d rows to %s", len(frame), path)
        return {"rows": len(frame), "path": path}


class StorageToRdbmsOperator(BaseOperator):
    """Load a CSV or Parquet file from Cloud Storage into a database table: the Airflow
    implementation of the ``storage.to_rdbms`` action.

    The hook of the file's storage (the Google provider's ``GCSHook`` for
    ``gs://``, see ``debussy.orchestrator.airflow.storages``) reads the file,
    and the destination's own
    Airflow hook (``MySqlHook``, ``PostgresHook``, ``SqliteHook``...: the hook
    of the connection's type, from its provider) writes the rows with
    ``insert_rows(replace=True)``: ``REPLACE`` on MySQL and SQLite,
    ``ON CONFLICT`` by primary key on PostgreSQL. A table without a primary key
    gets plain inserts, and a table that does not exist is created from the
    file's columns. The file is read as the local implementation reads it
    (``debussy.engine.pandas.reverse_etl.read_frame``).

    Without the provider of the connection's type (``debussy[airflow-mysql]``
    and so on), the operator logs a warning and writes with SQLAlchemy and the
    pure Python drivers, as local runs do (``debussy[mysql]``...), still with
    the Airflow connection's credentials. On MySQL the provider's hook
    replaces rows (``REPLACE``) and SQLAlchemy updates them
    (``ON DUPLICATE KEY UPDATE``): they differ only for table columns the file
    does not have.

    ``connection`` is an Airflow connection id, or a secret URI as in local
    runs (see ``airflow_conn_id``).
    """

    template_fields = ("storage_file_uri", "table_name")

    def __init__(
        self,
        *,
        storage_file_uri: str,
        table_name: str,
        connection: str,
        gcp_conn_id: str = "google_cloud_default",
        field_delimiter: str = ",",
        file_format: str = "csv",
        rdbms_type: str = "mysql",
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.storage_file_uri = storage_file_uri
        self.table_name = table_name
        self.connection = connection
        self.gcp_conn_id = gcp_conn_id
        self.field_delimiter = field_delimiter
        self.file_format = file_format
        # Used only when writing with SQLAlchemy; the connection's type decides.
        self.rdbms_type = rdbms_type

    def read(self) -> bytes:
        """The file's bytes, with the hook of its storage (``GCSHook`` for
        ``gs://``)."""
        return storages.read(self.storage_file_uri, self.gcp_conn_id, log_=self.log)

    def execute(self, context):
        from debussy.engine.pandas.reverse_etl import read_frame

        self.log.info("Reading %s", self.storage_file_uri)
        frame = read_frame(self.read(), self.file_format, self.field_delimiter)
        if frame.empty:
            self.log.info("No rows to load into %s", self.table_name)
            return 0
        schema = self.table_name.rpartition(".")[0]
        with airflow_conn_id(
            self.connection, self.rdbms_type, schema, self.gcp_conn_id
        ) as (conn_id, settings):
            hook = _database_hook(conn_id, self.log)
            if (
                hook is not None
                and schema
                and getattr(hook, "conn_type", None) == "sqlite"
            ):
                # SQLite has no schemas: the pandas engine attaches <schema>.db
                # next to the database file, which the provider's hook cannot.
                hook = None
            if hook is None:
                from debussy.engine.pandas.reverse_etl import upsert_frame

                settings = settings or _connection_settings(conn_id)
                rows = upsert_frame(settings, self.table_name, frame, self.rdbms_type)
                self.log.info("Loaded %d rows into %s", rows, self.table_name)
                return rows
            return self.write(hook, frame)

    def write(self, hook, frame) -> int:
        """Write ``frame`` with the provider's ``hook``."""
        from debussy.engine.pandas.reverse_etl import records

        if not self._table_exists(hook):
            self.log.info("Creating table %s", self.table_name)
            schema, _, table = self.table_name.rpartition(".")
            frame.to_sql(
                table,
                hook.get_sqlalchemy_engine(),
                schema=schema or None,
                index=False,
                method="multi",
            )
            return len(frame)
        rows = [tuple(row.values()) for row in records(frame)]
        keys = self._primary_keys(hook)
        hook.insert_rows(
            self.table_name,
            rows,
            target_fields=list(frame.columns),
            replace=bool(keys),
            replace_index=keys or None,
            commit_every=0,
        )
        self.log.info("Loaded %d rows into %s", len(rows), self.table_name)
        return len(rows)

    def _inspector(self, hook):
        from sqlalchemy import inspect

        return inspect(hook.get_sqlalchemy_engine())

    def _table_exists(self, hook) -> bool:
        schema, _, table = self.table_name.rpartition(".")
        return self._inspector(hook).has_table(table, schema=schema or None)

    def _primary_keys(self, hook) -> list[str]:
        schema, _, table = self.table_name.rpartition(".")
        constraint = self._inspector(hook).get_pk_constraint(
            table, schema=schema or None
        )
        return list(constraint.get("constrained_columns") or [])


class StageCredentialsOperator(BaseOperator):
    """Write a connection under ``folder_uri`` for a job that runs elsewhere,
    such as a Spark job (``debussy.provider.staged_credentials``). Returns the
    file's URI, which the job gets instead of the secret.

    ``connection`` is an Airflow connection id (Airflow's secrets backends
    apply) or a secret URI (``env:``, ``file:``, a Secret Manager secret, read
    with the credentials of ``gcp_conn_id``). ``storage_conn_id`` writes the
    file, with the hook of ``folder_uri``'s storage."""

    template_fields = ("folder_uri",)

    def __init__(
        self,
        connection: str,
        folder_uri: str,
        database: str | None = None,
        gcp_conn_id: str | None = None,
        storage_conn_id: str | None = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.connection = connection
        self.folder_uri = folder_uri
        self.database = database
        self.gcp_conn_id = gcp_conn_id
        self.storage_conn_id = storage_conn_id

    def execute(self, context):
        from debussy.provider.connections import is_secret_uri
        from debussy.provider.secrets import read_secret
        from debussy.provider.staged_credentials import credentials_file

        if is_secret_uri(self.connection):
            settings = read_secret(self.connection, conn_id=self.gcp_conn_id)
        else:
            settings = _connection_settings(self.connection)
        name, data = credentials_file(settings, self.database)
        uri = storages.replace_directory(
            self.folder_uri, name, data, self.storage_conn_id, log_=self.log
        )
        self.log.info("Staged the credentials of the job under %s", self.folder_uri)
        return uri


class DeleteCredentialsOperator(BaseOperator):
    """Delete the credentials ``StageCredentialsOperator`` wrote under
    ``folder_uri``."""

    template_fields = ("folder_uri",)

    def __init__(self, folder_uri: str, storage_conn_id: str | None = None, **kwargs):
        super().__init__(**kwargs)
        self.folder_uri = folder_uri
        self.storage_conn_id = storage_conn_id

    def execute(self, context):
        storages.delete_directory(self.folder_uri, self.storage_conn_id, log_=self.log)
        self.log.info("Deleted the staged credentials under %s", self.folder_uri)
