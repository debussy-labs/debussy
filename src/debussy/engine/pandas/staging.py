"""Move the rows of a staging table into a database table, and drop the staging table.

It is the local implementation of the ``rdbms.merge`` and ``rdbms.drop_table`` actions
(``debussy.core.contracts.actions.rdbms``).

The Spark engine's reverse ETL writes the exported files into a staging table
in parallel; ``merge_table`` then moves its rows into the destination in one
transaction, by the destination's primary key, so the destination never
holds part of a load. The statement is the one the database's entry has
(``upsert_statement`` in ``debussy.routing.database``).

A destination without a primary key gets ``INSERT ... SELECT``, and a
destination that does not exist is created with the staging table's
columns. Both tables are ``<schema>.<table>`` or ``<table>`` in the database
of the connection; a database without schemas makes the one of the table
exist (``debussy.engine.pandas.reverse_etl.attach_schema``). The SQL is built with SQLAlchemy, so the Airflow operators run the same statements
with the provider's hook (``merge_tables``, ``drop``).
"""

import logging
from typing import Any

from debussy.connections import resolve_connection
from debussy.engine.pandas.rdbms import connection_url
from debussy.engine.pandas.reverse_etl import (
    attach_schema,
    database_type,
    upsert_statement,
)
from debussy.registry.providers import DEFAULT_DATABASE

log = logging.getLogger(__name__)


def merge_table(
    source_table: str,
    table_name: str,
    connection: str,
    rdbms_type: str = DEFAULT_DATABASE,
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
    rdbms_type: str = DEFAULT_DATABASE,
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

    The schema of ``table_name`` is attached, on a database without schemas.
    """
    from sqlalchemy import create_engine

    db_type = database_type(settings, rdbms_type)
    schema = table_name.rpartition(".")[0]
    engine = create_engine(
        connection_url(db_type, settings, settings.get("database") or schema)
    )
    attach_schema(engine, schema)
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
            statement = upsert_statement(engine.dialect.name, target, columns, source)
            connection.execute(statement)
    log.info("Merged rows=%d from %s into %s", rows, source_table, table_name)
    return rows


def drop(engine, table_name: str) -> None:
    """Drop ``table_name`` with ``engine``, if it exists."""
    table = _reflect(engine, table_name)
    if table is None:
        log.info("No table %s to drop", table_name)
        return
    table.drop(engine)
    log.info("Dropped table %s", table_name)
