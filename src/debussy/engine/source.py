"""The source database of an ingestion, its tables, columns and comments.

The session is read-only, and only ``Source.read`` reads a row. No error shows the connection's host,
user or password.
"""

import logging
import re
from collections.abc import Callable, Generator
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from types import ModuleType
from typing import Any

from debussy.connections import read_only
from debussy.core.contracts.rows import Rows, cut_rows, first_rows
from debussy.core.contracts.types import NativeColumn
from debussy.engine.pandas.rdbms import connection_url, make_read_only
from debussy.registry.providers import missing_extra
from debussy.routing import rdbms
from debussy.routing.query import Query

log = logging.getLogger(__name__)

#: An address, in a driver's message about a host.
_ADDRESS = re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}\b|\b(?:[0-9a-f]*:){2,}[0-9a-f]+\b")
#: Below it, a word of the connection is not told from the rest of the message.
_SHORTEST_SECRET = 3


class SourceError(ValueError):
    """A source connection or catalog lookup failed."""


@dataclass(frozen=True)
class TableKeys:
    """The primary key of a table, and its foreign keys of one column.

    ``references`` has each of these columns -> the schema, if any, and the table that it
    names.
    """

    primary: tuple[str, ...] = ()
    references: dict[str, tuple[str | None, str]] = field(default_factory=dict)


@dataclass(frozen=True)
class Source:
    """An open source database."""

    entry: ModuleType
    connection: Any
    #: A driver's error, in one line that shows nothing of the connection.
    explain: Callable[[Exception], str]

    def _ask(self, what: str, function: Callable, *args):
        try:
            return function(self.connection, *args)
        except Exception as error:
            raise SourceError(f"{what}: {self.explain(error)}") from None

    def tables(self, schema: str | None = None) -> list[str]:
        """The tables of ``schema``, else of the default one."""
        return self._ask("Cannot list the tables", self.entry.tables, schema)

    def describe(self, query: str, what: str) -> list[NativeColumn]:
        """The columns of ``query``. ``what`` names it in an error."""
        query = query.strip().rstrip(";")
        columns = self._ask(what, self.entry.describe, query)
        names = [column.name.lower() for column in columns]
        twice = sorted({name for name in names if names.count(name) > 1})
        if twice:
            raise SourceError(
                f"{what}: more than one column is named {', '.join(twice)}"
            )
        return columns

    def read(self, query: str, limit: int) -> Rows:
        """The first ``limit`` rows of ``query``."""
        return self._ask("The query failed", self._read, query, limit)

    def _read(self, connection: Any, query: str, limit: int) -> Rows:
        if not hasattr(connection, "exec_driver_sql"):  # a connection of its own
            cursor = connection.cursor()
            try:
                cursor.execute(query)
                return first_rows(cursor, limit)
            finally:
                cursor.close()
        # Some drivers read every row, even those that nobody asks for.
        limit_rows = getattr(self.entry, "LIMIT_ROWS", None)
        if limit_rows:
            connection.exec_driver_sql(limit_rows.format(limit=limit + 1))
        # Without parameters, a % and a : are only text.
        options = {"stream_results": True, "no_parameters": True}
        result = connection.exec_driver_sql(query, execution_options=options)
        try:
            # Not with its cursor: SQLAlchemy has read some of the rows already.
            return cut_rows(result.keys(), result.fetchmany(limit + 1), limit)
        finally:
            result.close()

    def query_info(self, sql: str) -> Query:
        """Identify the table and columns using the source's SQL syntax."""
        return Query(
            sql, supports_from_only=getattr(self.entry, "SUPPORTS_FROM_ONLY", False)
        )

    def describe_table(self, table: str) -> list[NativeColumn]:
        """The columns of ``table``, a name as a query has it.

        An error, such as a column the user may not read, leaves the transaction usable.
        """
        nested = getattr(self.connection, "begin_nested", nullcontext)
        with nested():
            # The name is as the user's own query has it.
            query = f"SELECT * FROM {table}"  # noqa: S608
            return self.describe(query, f"cannot describe {table}")

    def table_comment(self, table: str) -> str | None:
        """Read a comment if supported, without failing the next catalog lookup."""
        lookup = getattr(self.entry, "table_comment", None)
        if lookup is None:
            return None
        nested = getattr(self.connection, "begin_nested", nullcontext)
        try:
            with nested():
                return lookup(self.connection, table)
        except Exception as error:
            # Catalog errors may contain internal identifiers or statement text.
            log.warning(
                "Cannot read the source table comment (%s)", type(error).__name__
            )
            return None

    def keys(self, table: str, schema: str | None = None) -> TableKeys:
        """The keys that the database declares for ``table``, a name with no quotes."""
        from sqlalchemy import inspect
        from sqlalchemy.exc import NoInspectionAvailable

        try:
            inspector = inspect(self.connection)
        except NoInspectionAvailable:  # a source with a connection of its own
            return TableKeys()
        what = f"Cannot read the keys of {table}"
        primary = self._ask(
            what, lambda _: inspector.get_pk_constraint(table, schema=schema)
        )
        foreign = self._ask(
            what, lambda _: inspector.get_foreign_keys(table, schema=schema)
        )
        return TableKeys(
            tuple(primary.get("constrained_columns") or ()),
            {
                key["constrained_columns"][0]: (
                    key.get("referred_schema"),
                    key["referred_table"],
                )
                for key in foreign
                if len(key["constrained_columns"]) == 1
            },
        )

    def quote(self, name: str) -> str:
        """``name`` as an identifier in a query."""
        return self.entry.quote(self.connection, name)


def source_entry(source_type: str) -> ModuleType:
    """The entry of the database ``source_type``."""
    entry = rdbms.find(source_type)
    if entry is None:
        raise SourceError(
            f"No database {source_type!r}: the databases are "
            f"{', '.join(sorted(rdbms.registered()))}"
        )
    return entry


@contextmanager
def open_source(source_type: str, settings: dict, database: str) -> Generator[Source]:
    """The source the connection ``settings`` describe, with a read-only session."""
    entry = source_entry(source_type)
    if hasattr(entry, "open_source"):
        with _own_source(entry, settings, database) as source:
            yield source
        return
    from sqlalchemy import create_engine

    url = connection_url(source_type, settings, database)
    explain = _explainer([url.host, url.username, url.password])
    if getattr(entry, "IS_FILE", False):
        _check_file(url.database)
    try:
        engine = create_engine(url)
    except Exception as error:
        raise _not_opened(error, explain) from None
    try:
        try:
            connection = engine.connect()
        except Exception as error:
            raise _not_opened(error, explain) from None
        with connection:
            if read_only(settings):
                make_read_only(connection)
            yield Source(entry, connection, explain)
    finally:
        engine.dispose()


@contextmanager
def _own_source(entry: ModuleType, settings: dict, database: str) -> Generator[Source]:
    explain = _explainer([settings.get(key) for key in ("host", "user", "password")])
    try:
        connection = entry.open_source(settings, database)
    except Exception as error:
        raise _not_opened(error, explain) from None
    try:
        yield Source(entry, connection, explain)
    finally:
        connection.close()


def _check_file(path: str | None) -> None:
    """A database that is a file must exist: opening it would create an empty one."""
    if path and path != ":memory:" and not Path(path).is_file():
        raise SourceError(f"The source connection's file does not exist: {path}")


def _not_opened(error: Exception, explain: Callable[[Exception], str]) -> Exception:
    if isinstance(error, ImportError):
        return SourceError(missing_extra(error) or str(error))
    return SourceError(f"Cannot connect to the source: {explain(error)}")


def _explainer(values: list) -> Callable[[Exception], str]:
    """How to write a driver's error without the ``values`` of its connection."""
    hidden = [str(v) for v in values if v and len(str(v)) >= _SHORTEST_SECRET]

    def explain(error: Exception) -> str:
        # SQLAlchemy's error adds the statement, which is not the user's.
        original = getattr(error, "orig", None) or error
        text = " ".join(str(original).split())
        for value in sorted(hidden, key=len, reverse=True):
            text = text.replace(value, "***")
        return f"{type(original).__name__}: {_ADDRESS.sub('***', text)}"

    return explain
