"""The entry of Ingres in the database registry (``debussy.routing.database``).

It is also the one of Actian X, Vector and the Actian Data Platform, as sources. They are
read through a DB-API connection over ODBC or JDBC, not with SQLAlchemy.
"""

from debussy.provider.platform.actian.connection import (
    DEFAULT_JDBC_PORT,
    JDBC_CLASS,
    READ_ONLY_SESSION,
    read_query,
)
from debussy.provider.platform.actian.types import column_type, iso_type

__all__ = ["READ_ONLY_SESSION", "column_type", "iso_type", "read_query"]

ALIASES = ()
#: The port is the Data Access Server's (``jdbc_port``), not the Ingres Net port of ODBC
#: (``port``).
JDBC = (
    JDBC_CLASS,
    "jdbc:ingres://{host}:{jdbc_port|"
    f"{DEFAULT_JDBC_PORT}"
    "}/{database}{jdbc_options|}",
)
JDBC_ARTIFACT = "com.ingres.jdbc:iijdbc"
