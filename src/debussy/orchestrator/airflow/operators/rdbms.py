"""Debussy's database operators, built on the Airflow providers' hooks.

They are for the steps no provider operator covers:

* ``RdbmsToStorageOperator``: the RDBMS ingestion with pandas, from a
  database to a storage file in the action's ``file_format`` (``parquet``
  by default).
* ``StorageToRdbmsOperator``: the reverse ETL's load into a database.

The other reverse ETL steps use the providers' operators directly
(``debussy.orchestrator.airflow.tasks.actions``). The storage hooks come from
the Airflow side of each provider
(``debussy.orchestrator.airflow.storages``), so this module holds
no cloud-specific code.
"""

from contextlib import closing

from airflow.sdk import BaseOperator

from debussy.core.contracts import types
from debussy.orchestrator.airflow import connections, storages
from debussy.registry.orchestrators import airflow_declared
from debussy.registry.providers import DEFAULT_DATABASE


class RdbmsToStorageOperator(BaseOperator):
    """Extract a query to a storage file.

    It is the Airflow implementation of the ``rdbms.to_storage`` action (the RDBMS
    ingestion's ``pandas`` engine).

    The source's own Airflow hook (``MySqlHook``, ``PostgresHook``,
    ``MsSqlHook``, ``SqliteHook``: the hook of the connection's type, from its
    provider) connects to it and the query is read into a DataFrame
    (``debussy.engine.pandas.rdbms.read_connection``), and the Google
    provider's ``GCSHook`` (the hook of ``output_uri``'s storage, see
    ``debussy.orchestrator.airflow.storages``) replaces the files under
    ``output_uri`` with one
    file in ``file_format`` (``parquet``). The hash key, the casts to the raw
    table's types and the file formats are the local implementation's
    (``debussy.engine.pandas.rdbms``).

    ``connection`` is the pipeline's ``source_connection``: a secret URI or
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
        storage_conn_id: str | None = None,
        column_types: dict[str, str] | None = None,
        file_format: str = "parquet",
        type_system: str | None = None,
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
        self.storage_conn_id = storage_conn_id
        self.column_types = types.iso_types(column_types or {}, type_system)

    def read(self):
        """The query result as a DataFrame with Arrow types.

        It is read as the local implementation reads it.
        """
        from debussy.engine.pandas import rdbms

        if rdbms.own_reader(self.source_type) is not None:
            # No Airflow provider has a hook for these: read as locally.
            settings = connections.source_settings(
                self.connection, self.storage_conn_id
            )
            return rdbms.read_frame(
                self.source_type,
                settings,
                self.database,
                self.query,
                self.column_types,
            )
        with connections.airflow_conn_id(
            self.connection, self.source_type, self.database, self.storage_conn_id
        ) as (conn_id, settings):
            hook = connections.database_hook(conn_id, self.log)
            if hook is not None:
                with closing(hook.get_conn()) as connection:
                    return rdbms.read_connection(
                        connection, self.query, self.source_type, self.column_types
                    )
            settings = settings or connections.connection_settings(conn_id)
            url = rdbms.connection_url(self.source_type, settings, self.database)
            return rdbms.read_query(url, self.query, column_types=self.column_types)

    def write(self, file_name: str, data: bytes) -> str:
        """Replace the files under ``output_uri`` with ``data``, as ``file_name``."""
        return storages.replace_directory(
            self.output_uri, file_name, data, self.storage_conn_id, log_=self.log
        )

    def execute(self, context):
        from debussy.engine.pandas.rdbms import file_writer, prepare_frame

        file_name, serialize = file_writer(self.file_format)
        frame = prepare_frame(self.read(), self.column_types)
        path = self.write(file_name, serialize(frame))
        self.log.info("Extracted %d rows to %s", len(frame), path)
        return {"rows": len(frame), "path": path}


class StorageToRdbmsOperator(BaseOperator):
    """Load CSV or Parquet files from storage into a database table.

    It is the Airflow implementation of the ``storage.to_rdbms`` action.

    ``storage_file_uri`` names a file, or files with ``*`` in the file name
    (the warehouse's sharded export, ``part-*.parquet``). The hook of their
    storage (the Google provider's ``GCSHook`` for ``gs://``, see
    ``debussy.orchestrator.airflow.storages``) lists them and
    downloads each one to a temporary folder, one at a time; each file is read
    in batches of ``batch_size`` rows, as the local implementation reads it
    (``debussy.engine.pandas.reverse_etl.iter_files``). The destination's own
    Airflow hook (``MySqlHook``, ``PostgresHook``, ``SqliteHook``...: the hook
    of the connection's type, from its provider) writes each batch with
    ``insert_rows(replace=True)``, committed on its own: ``REPLACE`` on MySQL
    and SQLite, ``ON CONFLICT`` by primary key on PostgreSQL. A table without
    a primary key gets plain inserts, and a table that does not exist is
    created from the first batch's columns. Memory holds one batch; a failed
    run leaves the batches already committed.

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
        storage_conn_id: str | None = None,
        field_delimiter: str = ",",
        file_format: str = "csv",
        rdbms_type: str = DEFAULT_DATABASE,
        batch_size: int | None = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        from debussy.engine.pandas.reverse_etl import (
            check_batch_size,
            check_file_format,
        )

        self.storage_file_uri = storage_file_uri
        self.table_name = table_name
        self.connection = connection
        self.storage_conn_id = storage_conn_id
        self.field_delimiter = field_delimiter
        self.file_format = check_file_format(file_format)
        # Used only when writing with SQLAlchemy; the connection's type decides.
        self.rdbms_type = rdbms_type
        self.batch_size = check_batch_size(batch_size)

    def files(self) -> list[str]:
        """The files to load, with the hook of their storage."""
        return storages.list_files(
            self.storage_file_uri, self.storage_conn_id, log_=self.log
        )

    def frames(self, files: list[str]):
        """The batches of ``files``, as DataFrames."""
        from debussy.engine.pandas.reverse_etl import iter_files

        def download(uri, path):
            storages.download(uri, path, self.storage_conn_id, log_=self.log)

        return iter_files(
            files, download, self.file_format, self.field_delimiter, self.batch_size
        )

    def execute(self, context):
        files = self.files()
        if not files:
            self.log.info("No files match %s", self.storage_file_uri)
            return 0
        frames = self.frames(files)
        schema = self.table_name.rpartition(".")[0]
        with connections.airflow_conn_id(
            self.connection, self.rdbms_type, schema, self.storage_conn_id
        ) as (conn_id, settings):
            hook = connections.database_hook(conn_id, self.log, schema)
            if hook is None:
                from debussy.engine.pandas.reverse_etl import upsert_frames

                settings = settings or connections.connection_settings(conn_id)
                rows = upsert_frames(settings, self.table_name, frames, self.rdbms_type)
            else:
                rows = self.write(hook, frames)
        self.log.info(
            "Loaded %d rows into %s from %d files", rows, self.table_name, len(files)
        )
        return rows

    def write(self, hook, frames) -> int:
        """Write ``frames`` with the provider's ``hook``, one commit per frame."""
        from debussy.engine.pandas.reverse_etl import records

        conn_type = getattr(hook, "conn_type", None)
        prepare_row = airflow_declared("HOOK_ROWS").get(conn_type, tuple)
        total = 0
        keys = None
        for frame in frames:
            if frame.empty:
                continue
            if keys is None:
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
                    keys = []
                    total += len(frame)
                    continue
                keys = self._primary_keys(hook)
            rows = [prepare_row(row.values()) for row in records(frame)]
            hook.insert_rows(
                self.table_name,
                rows,
                target_fields=list(frame.columns),
                replace=bool(keys),
                replace_index=keys or None,
                commit_every=0,
            )
            total += len(rows)
            self.log.info("Loaded rows=%d into %s so far", total, self.table_name)
        if not total:
            self.log.info("No rows to load into %s", self.table_name)
        return total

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
