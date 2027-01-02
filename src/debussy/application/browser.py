"""Explore the databases of a project: their tables, and the first rows of a query."""

import datetime as dt
from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from types import ModuleType
from typing import Any

from debussy.application.environment import project_environment_file
from debussy.application.errors import USER_ERRORS, ApplicationError
from debussy.connections import resolve_connection
from debussy.core.config.environment import ConfigEnvironment
from debussy.core.contracts.rows import Rows
from debussy.engine.source import Source, open_source
from debussy.routing import warehouse as warehouses
from debussy.routing.query import is_select
from debussy.routing.resources import SCHEMA_KEYS

#: The most rows that a person looks at.
MOST_ROWS = 500
#: The longest text of a value. The rest is cut.
_LONGEST = 2000


@dataclass(frozen=True)
class Database:
    """The warehouse of the project or, with a name, one of the connections."""

    connection: str = ""
    #: Of a connection: where its tables are, when it is not the default one.
    schema: str = ""


@dataclass(frozen=True)
class TextRows:
    """Rows as text, to show. ``None`` is a null."""

    columns: list[str]
    rows: list[list[str | None]]
    more: bool


def list_tables(database: Database, environment_file: str | None = None) -> list[str]:
    """The tables of ``database``, each with the name that a query gives it."""
    if not database.connection:
        return warehouse_tables(environment_file)
    with open_database(database) as source:
        schema = database.schema or None
        prefix = f"{source.quote(schema)}." if schema else ""
        return [f"{prefix}{source.quote(table)}" for table in source.tables(schema)]


def warehouse_tables(environment_file: str | None = None) -> list[str]:
    """The tables of the warehouse, each with the name that a query gives it."""
    environment, warehouse = _warehouse(environment_file, "tables")
    schemas = [getattr(environment, key) for key in SCHEMA_KEYS]
    return _ask(
        lambda: warehouse.tables(
            environment.catalog,
            [schema for schema in schemas if schema],
            connection_id=environment.warehouse_connection_id,
        )
    )


def warehouse_columns(
    tables: Sequence[str], environment_file: str | None = None
) -> dict[str, list[tuple[str, str]]]:
    """The name and the type of each column of ``tables``, named as in a query."""
    environment, warehouse = _warehouse(environment_file, "columns")
    return _ask(
        lambda: warehouse.columns(
            tables, connection_id=environment.warehouse_connection_id
        )
    )


def read_rows(
    database: Database,
    sql: str,
    limit: int = MOST_ROWS,
    environment_file: str | None = None,
) -> TextRows:
    """The first ``limit`` rows of the query ``sql``, which may only read."""
    sql = sql.strip().rstrip("; \n\t")
    if not is_select(sql):
        raise ApplicationError("Write one query, which starts with SELECT or WITH")
    if database.connection:
        with open_database(database) as source:
            found: Rows = source.read(sql, limit)
    else:
        environment, warehouse = _warehouse(environment_file, "read")
        found = _ask(
            lambda: warehouse.read(
                sql, limit, connection_id=environment.warehouse_connection_id
            )
        )
    rows = [[_text(value) for value in row] for row in found.rows]
    return TextRows(found.columns, rows, found.more)


def _warehouse(
    environment_file: str | None, function: str
) -> tuple[ConfigEnvironment, ModuleType]:
    """The environment of the project, and its warehouse, which has ``function``."""
    path = project_environment_file(environment_file)
    environment = ConfigEnvironment.load_from_file(str(path))
    name = warehouses.local_warehouse()
    module = warehouses.implementation(name)
    if not hasattr(module, function):
        raise ApplicationError(f"The warehouse {name} cannot be explored yet")
    return environment, module


def _ask(work: Callable[[], Any]) -> Any:
    """What ``work`` returns. An error of the database is the user's to read."""
    try:
        return work()
    except USER_ERRORS:
        raise
    except Exception as error:  # the query, credentials, permissions, network
        raise ApplicationError(f"{type(error).__name__}: {error}") from error


@contextmanager
def open_database(database: Database) -> Generator[Source]:
    """The source that the connection of ``database`` goes to, open."""
    settings = resolve_connection(database.connection)
    kind = settings.get("type")
    if not kind:
        raise ApplicationError(
            f"The connection {database.connection} does not say its type"
        )
    with open_source(kind, settings, settings.get("database") or "") as source:
        yield source


def _text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        text = f"0x{bytes(value[: _LONGEST // 2]).hex()}"
    elif isinstance(value, dt.datetime):
        text = value.isoformat(sep=" ")
    else:
        text = str(value)
    return text if len(text) <= _LONGEST else f"{text[:_LONGEST]}..."
