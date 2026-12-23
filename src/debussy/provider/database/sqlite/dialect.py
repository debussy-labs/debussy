"""The entry of SQLite in the database registry (``debussy.routing.rdbms``)."""

from pathlib import Path

from debussy.provider.database import quote, tables, update_on_conflict
from debussy.provider.database.sqlite.catalog import describe
from debussy.provider.database.sqlite.types import column_type, iso_type

__all__ = ["column_type", "describe", "iso_type", "quote", "tables"]

ALIASES = ()
#: Python's own ``sqlite3``.
DRIVER = "sqlite"
JDBC = ("org.sqlite.JDBC", "jdbc:sqlite:{path}")
JDBC_ARTIFACT = "org.xerial:sqlite-jdbc"
READ_ONLY_SESSION = "PRAGMA query_only = ON"
IS_FILE = True


def upsert_statement(table, columns: list[str], source=None):
    """``INSERT ... ON CONFLICT (<key>) DO UPDATE``, by the primary key of ``table``."""
    from sqlalchemy.dialects.sqlite import insert

    return update_on_conflict(insert, table, columns, source)


def attach_schema(engine, schema: str) -> str:
    """Attach ``<schema>.db`` next to the engine's database file.

    It is attached under the name ``schema`` on every connection of ``engine``: SQLite's
    stand-in for a schema. Returns the attached file's path.
    """
    from sqlalchemy import event

    database = engine.url.database
    if not database or database == ":memory:":
        raise ValueError(
            f"SQLite schema {schema!r} needs a database file: an in-memory "
            "database has no folder to put it in"
        )
    if not schema.replace("_", "").isalnum():
        raise ValueError(f"SQLite schema names are letters, digits and _: {schema!r}")
    path = str(Path(database).expanduser().resolve().parent / f"{schema}.db")

    @event.listens_for(engine, "connect")
    def _attach(dbapi_connection, _record):
        dbapi_connection.execute(f'ATTACH DATABASE ? AS "{schema}"', (path,))

    return path
