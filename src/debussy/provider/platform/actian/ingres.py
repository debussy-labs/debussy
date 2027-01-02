"""The entry of Ingres in the database registry (``debussy.routing.rdbms``).

It is also the one of Actian X, Vector and the Actian Data Platform, as sources. They are
read through a DB-API connection over ODBC or JDBC, not with SQLAlchemy.
"""

from debussy.provider.platform.actian.catalog import (
    describe,
    quote,
    table_comment,
    tables,
)
from debussy.provider.platform.actian.connection import (
    DEFAULT_JDBC_PORT,
    DEFAULT_PORT,
    JDBC_CLASS,
    READ_ONLY_SESSION,
    open_source,
    read_query,
)
from debussy.provider.platform.actian.types import column_type, iso_type

__all__ = [
    "READ_ONLY_SESSION",
    "column_type",
    "describe",
    "iso_type",
    "open_source",
    "quote",
    "read_query",
    "table_comment",
    "tables",
]

ALIASES = ()
PORT = DEFAULT_PORT
#: A text is not compared with a time.
TIMESTAMP_LITERAL = "TIMESTAMP '{value}'"
#: The port is the Data Access Server's (``jdbc_port``), not the Ingres Net port of ODBC
#: (``port``).
JDBC = (
    JDBC_CLASS,
    "jdbc:ingres://{host}:{jdbc_port|"
    f"{DEFAULT_JDBC_PORT}"
    "}/{database}{jdbc_options|}",
)
JDBC_ARTIFACT = "com.ingres.jdbc:iijdbc"
