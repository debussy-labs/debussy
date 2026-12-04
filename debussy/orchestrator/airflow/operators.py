"""Operators used by the reverse ETL pipelines.

``StorageToStorageOperator`` is ported from debussy_airflow 0.0.7, which is
discontinued and does not run on Airflow 3. ``StorageToRdbmsOperator`` is
built on the Airflow providers' hooks.
"""

import os
from collections.abc import Callable
from uuid import uuid4

from airflow.sdk import BaseHook, BaseOperator

from debussy.orchestrator.airflow.hooks import StorageHookInterface


class StorageToStorageOperator(BaseOperator):
    """Download data from origin and upload it to destination."""

    template_fields = ("origin_file_uri", "destination_file_uri")

    def __init__(
        self,
        origin_storage_hook: StorageHookInterface,
        origin_file_uri,
        destination_storage_hook: StorageHookInterface,
        destination_file_uri,
        temp_folder="/tmp",
        is_dir=False,
        file_filter_fn: Callable[[dict, str], bool] | None = None,
        file_transformer_fn: Callable[[str], str] | None = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.origin_storage_hook = origin_storage_hook
        self.destination_storage_hook = destination_storage_hook
        self.origin_file_uri = origin_file_uri
        self.destination_file_uri = destination_file_uri
        self.temp_folder = temp_folder
        self.is_dir = is_dir
        self.file_filter_fn = file_filter_fn or (lambda context, file_name: True)
        self.file_transformer_fn = file_transformer_fn or (
            lambda tmp_file_uri: tmp_file_uri
        )
        self._temp_folder = temp_folder

    def file_to_file(self, origin_file_uri, destination_file_uri):
        self.log.info("Retrieving data from %s", origin_file_uri)
        tmp_filepath = os.path.join(
            self._temp_folder, self.origin_storage_hook.basename(origin_file_uri)
        )
        self.origin_storage_hook.download_file(origin_file_uri, tmp_filepath)
        transformed_file_uri = self.file_transformer_fn(tmp_filepath)
        self.log.info("Uploading data to %s", destination_file_uri)
        self.destination_storage_hook.upload_file(
            destination_file_uri, transformed_file_uri
        )

    def folder_to_folder(self, context):
        for file_name in self.origin_storage_hook.list_dir(self.origin_file_uri):
            if self.file_filter_fn(context, file_name):
                origin = os.path.join(self.origin_file_uri, file_name)
                destination = os.path.join(self.destination_file_uri, file_name)
                self.file_to_file(origin, destination)

    def execute(self, context):
        uri_to_name = self.origin_file_uri.replace("/", "__").replace("\\", "__")
        self._temp_folder = os.path.join(self.temp_folder, f"{uri_to_name}-{uuid4()}")
        os.mkdir(self._temp_folder)
        if self.is_dir:
            self.folder_to_folder(context)
        else:
            self.file_to_file(self.origin_file_uri, self.destination_file_uri)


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
