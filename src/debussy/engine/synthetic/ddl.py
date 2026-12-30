"""The tables of a pipeline in its database: created, extended and emptied.

SQLAlchemy writes the statements of each database, with the column types of its entry
(``debussy.routing.rdbms``). The descriptions become the comments of the tables and the
columns, where the database has them.
"""

import logging
from types import ModuleType

from sqlalchemy import (
    Column,
    ForeignKeyConstraint,
    Index,
    MetaData,
    PrimaryKeyConstraint,
    UniqueConstraint,
    inspect,
)
from sqlalchemy import Table as SqlTable
from sqlalchemy.schema import SetColumnComment
from sqlalchemy.types import UserDefinedType

from debussy.engine.synthetic import definitions

log = logging.getLogger(__name__)

#: The names of the constraints and the indexes, the same in every database.
_NAMES = {
    "pk": "pk_%(table_name)s",
    "fk": "fk_%(table_name)s_%(column_0_N_name)s",
    "uq": "uq_%(table_name)s_%(column_0_N_name)s",
    "ix": "ix_%(table_name)s_%(column_0_N_name)s",
}


class _NativeType(UserDefinedType):
    """A column type as the database writes it."""

    cache_ok = True

    def __init__(self, native: str):
        self.native = native

    def get_col_spec(self, **_) -> str:
        return self.native


def metadata(tables: dict[str, definitions.Table], entry: ModuleType) -> MetaData:
    """The SQLAlchemy tables of ``tables``, for the database of ``entry``."""
    found = MetaData(naming_convention=_NAMES)
    for table in tables.values():
        SqlTable(table.name, found, *_parts(table, entry), comment=table.description)
    return found


def _parts(table: definitions.Table, entry: ModuleType) -> list:
    parts: list = [
        Column(
            column.name,
            _NativeType(entry.column_type(column.as_contract())),
            nullable=table.is_nullable(column),
            autoincrement=False,
            comment=column.description,
        )
        for column in table.columns.values()
    ]
    parts.append(PrimaryKeyConstraint(*table.primary_key))
    for key in table.foreign_keys:
        references = [f"{key.table}.{name}" for name in key.references]
        parts.append(ForeignKeyConstraint(key.columns, references))
        if key.columns != table.primary_key[: len(key.columns)]:
            parts.append(Index(None, *key.columns))
    for column in table.columns.values():
        # Some databases allow one null only in a unique column, and none indexes a
        # long text.
        length = column.type.length or 0
        if (
            column.unique
            and (column.name,) != table.primary_key
            and not table.is_nullable(column)
            and (length or column.type.name not in ("CHAR", "VARCHAR"))
            and length <= definitions.MAX_KEY_LENGTH
        ):
            parts.append(UniqueConstraint(column.name))
    return parts


def prepare(engine, found: MetaData) -> dict[str, list[str]]:
    """Create the missing tables, and add the new columns of the others.

    Returns the names of the tables created and of the columns added.
    """
    with engine.begin() as connection:
        existing = set(inspect(connection).get_table_names())
        added = [
            f"{table.name}.{column.name}"
            for table in found.sorted_tables
            if table.name in existing
            for column in _add_columns(connection, table)
        ]
        found.create_all(connection)
    created = [
        table.name for table in found.sorted_tables if table.name not in existing
    ]
    log.info("created tables=%s added columns=%s", created, added)
    return {"created": created, "added": added}


def _add_columns(connection, table: SqlTable) -> list[Column]:
    present = {
        column["name"].lower() for column in inspect(connection).get_columns(table.name)
    }
    missing = [column for column in table.columns if column.name.lower() not in present]
    for column in missing:
        if not column.nullable or column.foreign_keys:
            raise ValueError(
                f"Table {table.name} exists without the column {column.name}: only a "
                "column that may be null, with no foreign key, is added to a table. "
                "Drop the table to have it created again"
            )
    dialect = connection.dialect
    compiler = dialect.ddl_compiler(dialect, None)
    for column in missing:
        name = dialect.identifier_preparer.format_table(table)
        specification = compiler.get_column_specification(column)
        # It has the comment where a column definition may have one.
        connection.exec_driver_sql(f"ALTER TABLE {name} ADD {specification}")
        if column.comment and dialect.supports_comments and not dialect.inline_comments:
            connection.execute(SetColumnComment(column))
    return missing


def empty(engine, found: MetaData, tables: dict[str, definitions.Table]) -> None:
    """Delete every row of the tables, those that reference others first."""
    with engine.begin() as connection:
        for table in reversed(found.sorted_tables):
            for key in tables[table.name].foreign_keys:
                if key.table == table.name:
                    # A row cannot go while another one references it.
                    nulls = dict.fromkeys(key.columns)
                    connection.execute(table.update().values(nulls))
            connection.execute(table.delete())
            log.info("emptied table=%s", table.name)
