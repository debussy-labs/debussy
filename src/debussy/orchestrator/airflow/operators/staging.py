"""``MergeTableOperator`` and ``DropTableOperator``.

They are the Airflow implementations of ``rdbms.merge`` and ``rdbms.drop_table``, which
finish the Spark engine's reverse ETL to a database
(``debussy.core.contracts.actions.rdbms``).

Both run the statements of the local implementation
(``debussy.engine.pandas.staging``) with the SQLAlchemy engine of the
destination's own Airflow hook (``MySqlHook``, ``PostgresHook``...). Without
the provider of the connection's type, or for a SQLite table in a schema
(an attached file, which the provider's hook cannot attach), they use
SQLAlchemy and the pure Python drivers, as local runs do, with the
connection's credentials.

``connection`` is an Airflow connection id, or a secret URI as in local runs
(``debussy.orchestrator.airflow.connections.airflow_conn_id``).
"""

from contextlib import contextmanager

from airflow.sdk import BaseOperator

from debussy.orchestrator.airflow import connections


class _StagingOperator(BaseOperator):
    def __init__(
        self,
        *,
        connection: str,
        rdbms_type: str = "mysql",
        storage_conn_id: str | None = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.connection = connection
        self.rdbms_type = rdbms_type
        self.storage_conn_id = storage_conn_id

    @contextmanager
    def engine(self, table_name: str):
        """A SQLAlchemy engine for the destination.

        It is the provider hook's, or one built from the connection's settings.
        """
        from debussy.engine.pandas.staging import settings_engine

        schema = table_name.rpartition(".")[0]
        with connections.airflow_conn_id(
            self.connection, self.rdbms_type, schema, self.storage_conn_id
        ) as (conn_id, settings):
            hook = connections.database_hook(conn_id, self.log)
            if (
                hook is not None
                and schema
                and getattr(hook, "conn_type", None) == "sqlite"
            ):
                hook = None
            if hook is not None:
                yield hook.get_sqlalchemy_engine()
                return
            settings = settings or connections.connection_settings(conn_id)
            engine = settings_engine(settings, table_name, self.rdbms_type)
            try:
                yield engine
            finally:
                engine.dispose()


class MergeTableOperator(_StagingOperator):
    """Move the rows of ``source_table`` into ``table_name`` in one transaction.

    It merges by ``table_name``'s primary key. Returns the rows moved.
    """

    template_fields = ("source_table", "table_name")

    def __init__(self, *, source_table: str, table_name: str, **kwargs):
        super().__init__(**kwargs)
        self.source_table = source_table
        self.table_name = table_name

    def execute(self, context):
        from debussy.engine.pandas.staging import merge_tables

        with self.engine(self.table_name) as engine:
            return merge_tables(engine, self.source_table, self.table_name)


class DropTableOperator(_StagingOperator):
    """Drop ``table_name``, if it exists."""

    template_fields = ("table_name",)

    def __init__(self, *, table_name: str, **kwargs):
        super().__init__(**kwargs)
        self.table_name = table_name

    def execute(self, context):
        from debussy.engine.pandas.staging import drop

        with self.engine(self.table_name) as engine:
            drop(engine, self.table_name)
        return self.table_name
