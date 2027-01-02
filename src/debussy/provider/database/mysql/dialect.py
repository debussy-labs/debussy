"""The entry of MySQL in the database registry (``debussy.routing.rdbms``)."""

from debussy.provider.database import quote, split_key, table_comment, tables
from debussy.provider.database.mysql.catalog import describe
from debussy.provider.database.mysql.types import column_type, iso_type

__all__ = ["column_type", "describe", "iso_type", "quote", "table_comment", "tables"]

ALIASES = ("mariadb",)
PORT = 3306
#: PyMySQL (``debussy[mysql]``), which is pure Python.
DRIVER = "mysql+pymysql"
JDBC = (
    "com.mysql.cj.jdbc.Driver",
    "jdbc:mysql://{host}:{jdbc_port|port}/{database}{jdbc_options|}",
)
JDBC_ARTIFACT = "com.mysql:mysql-connector-j"
READ_ONLY_SESSION = "SET TRANSACTION READ ONLY"
LIMIT_ROWS = "SET SESSION SQL_SELECT_LIMIT = {limit}"


def upsert_statement(table, columns: list[str], source=None):
    """``INSERT ... ON DUPLICATE KEY UPDATE``, by the primary key of ``table``."""
    from sqlalchemy import select
    from sqlalchemy.dialects.mysql import insert

    keys, updated = split_key(table, columns)
    statement = insert(table)
    if source is not None:
        rows = select(*(source.c[column] for column in columns))
        statement = statement.from_select(columns, rows)
    # With nothing to update, set the key to itself: the row is kept.
    updates = {c: statement.inserted[c] for c in updated or keys[:1]}
    return statement.on_duplicate_key_update(updates)
