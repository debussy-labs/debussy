"""Move the rows of a staging table into a database table, and drop the staging table.

It is the local implementation of the ``rdbms.merge`` and ``rdbms.drop_table`` actions
(``debussy.core.contracts.actions.rdbms``).

The Spark engine's reverse ETL writes the exported files into a staging table
in parallel; ``merge_table`` then moves its rows into the destination in one
transaction, by the destination's primary key, so the destination never
holds part of a load:

==========  =====================================================
database    statement
==========  =====================================================
mysql       ``INSERT ... SELECT ... ON DUPLICATE KEY UPDATE``
postgresql  ``INSERT ... SELECT ... ON CONFLICT (<key>) DO UPDATE``
sqlite      ``INSERT ... SELECT ... ON CONFLICT (<key>) DO UPDATE``
mssql       ``MERGE ... USING <staging> ...``
==========  =====================================================

A destination without a primary key gets ``INSERT ... SELECT``, and a
destination that does not exist is created with the staging table's
columns. Both tables are ``<schema>.<table>`` or ``<table>`` in the database
of the connection; on SQLite a schema is the file ``<schema>.db`` next to
the database (``debussy.engine.pandas.reverse_etl.sqlite_attach``). The SQL
is built with SQLAlchemy, so the Airflow operators run the same statements
with the provider's hook (``merge_tables``, ``drop``).
"""

import logging
from typing import Any

from debussy.connections import resolve_connection
from debussy.engine.pandas.rdbms import connection_url
from debussy.engine.pandas.reverse_etl import database_type, sqlite_attach

log = logging.getLogger(__name__)


def merge_table(
    source_table: str,
    table_name: str,
    connection: str,
    rdbms_type: str = "mysql",
    storage_conn_id: str | None = None,
) -> dict[str, Any]:
    """Move the rows of ``source_table`` into ``table_name``, in one transaction.

    Returns the number of rows and the table.
    """
    settings = resolve_connection(connection, storage_conn_id=storage_conn_id)
    engine = settings_engine(settings, table_name, rdbms_type)
    try:
        rows = merge_tables(engine, source_table, table_name)
    finally:
        engine.dispose()
    return {"rows": rows, "table": table_name}


def drop_table(
    table_name: str,
    connection: str,
    rdbms_type: str = "mysql",
    storage_conn_id: str | None = None,
) -> str:
    """Drop ``table_name``, if it exists. Returns the table."""
    settings = resolve_connection(connection, storage_conn_id=storage_conn_id)
    engine = settings_engine(settings, table_name, rdbms_type)
    try:
        drop(engine, table_name)
    finally:
        engine.dispose()
    return table_name


def settings_engine(settings: dict, table_name: str, rdbms_type: str):
    """A SQLAlchemy engine for the connection ``settings``.

    The SQLite schema of ``table_name`` is attached.
    """
    from sqlalchemy import create_engine

    db_type = database_type(settings, rdbms_type)
    schema = table_name.rpartition(".")[0]
    engine = create_engine(
        connection_url(db_type, settings, settings.get("database") or schema)
    )
    if engine.dialect.name == "sqlite" and schema:
        sqlite_attach(engine, schema)
    return engine


def _split(table_name: str) -> tuple[str | None, str]:
    schema, _, table = table_name.rpartition(".")
    return schema or None, table


def _reflect(engine, table_name: str):
    from sqlalchemy import MetaData, Table
    from sqlalchemy.exc import NoSuchTableError

    schema, table = _split(table_name)
    try:
        return Table(table, MetaData(), schema=schema, autoload_with=engine)
    except NoSuchTableError:
        return None


def merge_tables(engine, source_table: str, table_name: str) -> int:
    """Move the rows of ``source_table`` into ``table_name`` with ``engine``.

    It is in one transaction. Returns the number of rows moved.
    """
    from sqlalchemy import Column, MetaData, Table, func, select

    source = _reflect(engine, source_table)
    if source is None:
        raise ValueError(f"Staging table {source_table} does not exist")
    target = _reflect(engine, table_name)
    with engine.begin() as connection:
        if target is None:
            log.info("Creating table %s", table_name)
            schema, table = _split(table_name)
            target = Table(
                table,
                MetaData(),
                *(Column(column.name, column.type) for column in source.columns),
                schema=schema,
            )
            target.create(connection)
        columns = [c.name for c in source.columns]
        unknown = set(columns) - set(target.columns.keys())
        if unknown:
            raise ValueError(f"Columns {sorted(unknown)} are not in table {table_name}")
        rows = connection.execute(select(func.count()).select_from(source)).scalar()
        if rows:
            statement = merge_statement(engine.dialect.name, source, target, columns)
            connection.execute(statement)
    log.info("Merged rows=%d from %s into %s", rows, source_table, table_name)
    return rows


def merge_statement(dialect: str, source, target, columns: list[str]):
    """The statement that moves the rows of the table ``source`` into ``target``.

    It merges by ``target``'s primary key.
    """
    from sqlalchemy import insert, select, true

    keys = [column.name for column in target.primary_key.columns]
    updated = [column for column in columns if column not in keys]
    rows = select(*(source.c[column] for column in columns))
    if not keys:
        return insert(target).from_select(columns, rows)
    if dialect in ("mysql", "mariadb"):
        from sqlalchemy.dialects.mysql import insert as mysql_insert

        statement = mysql_insert(target).from_select(columns, rows)
        # With nothing to update, set the key to itself: the row is kept.
        updates = {c: statement.inserted[c] for c in updated or keys[:1]}
        return statement.on_duplicate_key_update(updates)
    if dialect in ("postgresql", "sqlite"):
        if dialect == "postgresql":
            from sqlalchemy.dialects.postgresql import insert as dialect_insert
        else:
            from sqlalchemy.dialects.sqlite import insert as dialect_insert
        # SQLite reads ``SELECT ... FROM s ON CONFLICT`` as a join without a
        # WHERE: its documentation asks for one.
        statement = dialect_insert(target).from_select(columns, rows.where(true()))
        if not updated:
            return statement.on_conflict_do_nothing(index_elements=keys)
        return statement.on_conflict_do_update(
            index_elements=keys, set_={c: statement.excluded[c] for c in updated}
        )
    if dialect == "mssql":
        return table_merge_statement(source, target, columns, keys)
    raise NotImplementedError(f"Merge into {dialect} is not supported")


def table_merge_statement(source, target, columns: list[str], keys: list[str]):
    """A SQL Server ``MERGE`` of the table ``source`` into ``target`` by ``keys``.

    SQLAlchemy has no MERGE construct, so the statement is text with quoted identifiers.
    """
    from sqlalchemy import text
    from sqlalchemy.dialects import mssql

    preparer = mssql.dialect().identifier_preparer
    quoted = [preparer.quote(column) for column in columns]
    names = ", ".join(quoted)
    match = " AND ".join(
        f"target.{preparer.quote(key)} = source.{preparer.quote(key)}" for key in keys
    )
    sql = (
        f"MERGE INTO {preparer.format_table(target)} WITH (HOLDLOCK) AS target "
        f"USING {preparer.format_table(source)} AS source ON {match}"
    )
    updated = [preparer.quote(c) for c in columns if c not in keys]
    if updated:
        sets = ", ".join(f"target.{c} = source.{c}" for c in updated)
        sql += f" WHEN MATCHED THEN UPDATE SET {sets}"
    inserted = ", ".join(f"source.{c}" for c in quoted)
    sql += f" WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({inserted});"
    return text(sql)


def drop(engine, table_name: str) -> None:
    """Drop ``table_name`` with ``engine``, if it exists."""
    table = _reflect(engine, table_name)
    if table is None:
        log.info("No table %s to drop", table_name)
        return
    table.drop(engine)
    log.info("Dropped table %s", table_name)
