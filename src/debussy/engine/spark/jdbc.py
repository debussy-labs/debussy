"""The JDBC driver and URL of each database the Spark engine reads and writes.

It reads for the RDBMS ingestion and writes for the reverse ETL. The jobs fill the
placeholders from the staged credentials (the connection's keys); ``{a|b}`` takes ``a``,
else ``b``, and a last part that is no key name is the default:

* ``{host}``, ``{database}`` and, for SQLite, ``{path}``;
* ``{jdbc_port|port}``: the connection's ``jdbc_port``, else its ``port``.
  They differ only when the database serves JDBC on another port: Ingres'
  Data Access Server (default 27839), not the Ingres Net port of ODBC;
* ``{jdbc_options|}`` (not SQLite): the connection's ``jdbc_options``, appended to the
  URL as written, so with the database's own separator (``?useSSL=true``
  for MySQL, ``;encrypt=true`` for SQL Server, ``?sslmode=require`` for
  PostgreSQL, ``;encryption=on`` for Ingres). Default: none.

The database's entry has both (``JDBC`` in ``debussy.routing.rdbms``). The driver's
jar comes with the pipeline's ``engine.packages`` (its Maven coordinate,
``driver_artifacts`` lists them) or the cluster's libraries; Debussy adds none, so the
pipeline chooses the driver's version. A job whose driver is missing fails with a message
that says so.
"""

from importlib import import_module

from debussy.routing import rdbms as rdbms_routing


def driver_artifacts() -> dict[str, str]:
    """The Maven ``group:artifact`` of the JDBC driver of each database.

    It goes in ``engine.packages`` with a version, such as
    ``com.ingres.jdbc:iijdbc:12.1-4.6.5``.
    """
    return {
        name: import_module(module).JDBC_ARTIFACT
        for name, module in rdbms_routing.registered().items()
    }


def jdbc(database_type: str, hint: str = "") -> tuple[str, str]:
    """The JDBC driver and URL of ``database_type``.

    ``hint`` ends the error for an unknown type.
    """
    entry = rdbms_routing.find(database_type)
    if entry is None:
        raise ValueError(
            f"The Spark engine has no JDBC driver for {database_type!r}; "
            f"expected one of {sorted(rdbms_routing.registered())}{hint}"
        )
    return entry.JDBC
