"""Debussy's own operators, built on the Airflow providers' hooks, for the
steps no provider operator covers:

* ``StorageToRdbmsOperator``: the reverse ETL's load into a database.
* ``StorageToStorageOperator``: a copy between any two storages (Cloud
  Storage, S3, Azure Blob Storage, Azure Data Lake Storage Gen2, SFTP, a local
  path), for the pairs without a provider transfer operator.

The other reverse ETL steps use the providers' operators directly
(``operator_actions``).
"""

import os
import shutil
import tempfile
from urllib.parse import urlsplit

from airflow.sdk import BaseHook, BaseOperator


def _bucket_and_key(uri: str, scheme: str) -> tuple[str, str]:
    """The bucket and key of ``<scheme>://<bucket>/<key>``."""
    if not uri.startswith(f"{scheme}://"):
        raise ValueError(f"Expected a {scheme}:// URI, got {uri!r}")
    bucket, _, key = uri[len(scheme) + 3 :].partition("/")
    if not bucket or not key:
        raise ValueError(f"{uri!r} must name a bucket and an object")
    return bucket, key


def _container_and_path(uri: str) -> tuple[str, str]:
    """The container (or file system) and path of an Azure URI,
    ``<scheme>://<container>@<account>.<host>/<path>``: ``wasbs://`` for Blob
    Storage, ``abfss://`` for Data Lake Storage Gen2. The account comes from
    the Airflow connection."""
    parts = urlsplit(uri)
    if parts.scheme not in ("wasb", "wasbs", "abfs", "abfss"):
        raise ValueError(f"Expected a wasbs:// or abfss:// URI, got {uri!r}")
    container = parts.netloc.partition("@")[0]
    path = parts.path.lstrip("/")
    if not container or not path:
        raise ValueError(f"{uri!r} must name a container and a path")
    return container, path


def _gcs_download(uri, local_path, conn_id):
    from airflow.providers.google.cloud.hooks.gcs import GCSHook

    bucket, name = _bucket_and_key(uri, "gs")
    GCSHook(gcp_conn_id=conn_id).download(bucket, name, filename=local_path)


def _gcs_upload(local_path, uri, conn_id):
    from airflow.providers.google.cloud.hooks.gcs import GCSHook

    bucket, name = _bucket_and_key(uri, "gs")
    GCSHook(gcp_conn_id=conn_id).upload(bucket, name, filename=local_path)


def _s3_download(uri, local_path, conn_id):
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    bucket, key = _bucket_and_key(uri, "s3")
    S3Hook(aws_conn_id=conn_id).get_conn().download_file(bucket, key, local_path)


def _s3_upload(local_path, uri, conn_id):
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    bucket, key = _bucket_and_key(uri, "s3")
    S3Hook(aws_conn_id=conn_id).load_file(
        filename=local_path, key=key, bucket_name=bucket, replace=True
    )


def _azure_blob_download(uri, local_path, conn_id):
    from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

    container, blob = _container_and_path(uri)
    WasbHook(wasb_conn_id=conn_id).get_file(local_path, container, blob)


def _azure_blob_upload(local_path, uri, conn_id):
    from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

    container, blob = _container_and_path(uri)
    WasbHook(wasb_conn_id=conn_id).load_file(
        local_path, container, blob, overwrite=True
    )


def _adls_download(uri, local_path, conn_id):
    from airflow.providers.microsoft.azure.hooks.data_lake import (
        AzureDataLakeStorageV2Hook,
    )

    file_system, path = _container_and_path(uri)
    hook = AzureDataLakeStorageV2Hook(adls_conn_id=conn_id)
    data = hook.get_file_system(file_system).get_file_client(path).download_file()
    with open(local_path, "wb") as file:
        data.readinto(file)


def _adls_upload(local_path, uri, conn_id):
    from airflow.providers.microsoft.azure.hooks.data_lake import (
        AzureDataLakeStorageV2Hook,
    )

    file_system, path = _container_and_path(uri)
    AzureDataLakeStorageV2Hook(adls_conn_id=conn_id).upload_file(
        file_system, path, local_path, overwrite=True
    )


def _sftp_download(path, local_path, conn_id):
    from airflow.providers.sftp.hooks.sftp import SFTPHook

    SFTPHook(ssh_conn_id=conn_id).retrieve_file(path, local_path)


def _sftp_upload(local_path, path, conn_id):
    from airflow.providers.sftp.hooks.sftp import SFTPHook

    hook = SFTPHook(ssh_conn_id=conn_id)
    directory = os.path.dirname(path)
    if directory:
        hook.create_directory(directory)
    hook.store_file(path, local_path)


def _local_download(path, local_path, conn_id):
    shutil.copyfile(path, local_path)


def _local_upload(local_path, path, conn_id):
    directory = os.path.dirname(path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    shutil.copyfile(local_path, path)


#: Storage type -> (download, upload), each with the provider's hook.
STORAGES = {
    "gcs": (_gcs_download, _gcs_upload),
    "s3": (_s3_download, _s3_upload),
    "azure_blob": (_azure_blob_download, _azure_blob_upload),
    "adls": (_adls_download, _adls_upload),
    "sftp": (_sftp_download, _sftp_upload),
    "local": (_local_download, _local_upload),
}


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
    connection ids are the hooks' (``gcp_conn_id``, ``aws_conn_id``...).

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
        for storage_type in (source_type, destination_type):
            if storage_type not in STORAGES:
                raise ValueError(
                    f"Unsupported storage type {storage_type!r}: use "
                    f"{', '.join(STORAGES)}"
                )
        self.source_uri = source_uri
        self.destination_uri = destination_uri
        self.source_type = source_type
        self.destination_type = destination_type
        self.source_conn_id = source_conn_id
        self.destination_conn_id = destination_conn_id
        self.keep_file_name = keep_file_name

    def execute(self, context):
        download = STORAGES[self.source_type][0]
        upload = STORAGES[self.destination_type][1]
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


class StorageToRdbmsOperator(BaseOperator):
    """Load a CSV or Parquet file from Cloud Storage into a database table: the Airflow
    implementation of the ``storage.to_rdbms`` action.

    The Google provider's ``GCSHook`` reads the file, and the destination's own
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

    ``connection`` is an Airflow connection id (Airflow's secrets backends
    apply, so it may live in Secret Manager). Secret URIs (``env:``...) are for
    local runs.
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
        if not self.storage_file_uri.startswith("gs://"):
            with open(self.storage_file_uri, "rb") as file:
                return file.read()
        from airflow.providers.google.cloud.hooks.gcs import GCSHook, _parse_gcs_url

        bucket, object_name = _parse_gcs_url(self.storage_file_uri)
        return GCSHook(gcp_conn_id=self.gcp_conn_id).download(bucket, object_name)

    def get_db_hook(self):
        """The Airflow hook of the destination connection, or None when the
        provider of its type is not installed."""
        from airflow.sdk.exceptions import AirflowException

        from debussy.provider.connections import is_secret_uri

        if is_secret_uri(self.connection):
            raise ValueError(
                f"On Airflow the destination is an Airflow connection id, not "
                f"{self.connection!r}: keep the connection in Airflow, or in a "
                "secrets backend such as Secret Manager"
            )
        conn = BaseHook.get_connection(self.connection)
        try:
            return conn.get_hook()
        except AirflowException as error:
            if "Unknown hook type" not in str(error):
                raise
        provider = PROVIDER_PACKAGES.get(conn.conn_type, "the Airflow provider")
        self.log.warning(
            "No Airflow hook for connection %s (type %s): %s is not installed. "
            "Writing with SQLAlchemy instead, as in local runs.",
            self.connection,
            conn.conn_type,
            provider,
        )
        return None

    def connection_settings(self) -> dict:
        """The Airflow connection as the settings the pandas engine takes."""
        conn = BaseHook.get_connection(self.connection)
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

    def execute(self, context):
        from debussy.engine.pandas.reverse_etl import read_frame, records

        self.log.info("Reading %s", self.storage_file_uri)
        frame = read_frame(self.read(), self.file_format, self.field_delimiter)
        if frame.empty:
            self.log.info("No rows to load into %s", self.table_name)
            return 0
        hook = self.get_db_hook()
        if hook is None:
            from debussy.engine.pandas.reverse_etl import upsert_frame

            rows = upsert_frame(
                self.connection_settings(), self.table_name, frame, self.rdbms_type
            )
            self.log.info("Loaded %d rows into %s", rows, self.table_name)
            return rows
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
