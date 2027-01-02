"""The entry of PostgreSQL in the database registry (``debussy.routing.rdbms``)."""

from debussy.provider.database import quote, tables, update_on_conflict
from debussy.provider.database.postgresql.catalog import describe, table_comment
from debussy.provider.database.postgresql.types import column_type, iso_type

__all__ = ["column_type", "describe", "iso_type", "quote", "table_comment", "tables"]

ALIASES = ("postgres",)
PORT = 5432
SUPPORTS_FROM_ONLY = True
#: psycopg 3 (``debussy[postgresql]``).
DRIVER = "postgresql+psycopg"
JDBC = (
    "org.postgresql.Driver",
    "jdbc:postgresql://{host}:{jdbc_port|port}/{database}{jdbc_options|}",
)
JDBC_ARTIFACT = "org.postgresql:postgresql"
READ_ONLY_SESSION = "SET TRANSACTION READ ONLY"


def upsert_statement(table, columns: list[str], source=None):
    """``INSERT ... ON CONFLICT (<key>) DO UPDATE``, by the primary key of ``table``."""
    from sqlalchemy.dialects.postgresql import insert

    return update_on_conflict(insert, table, columns, source)
