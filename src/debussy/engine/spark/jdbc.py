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

The driver's jar comes with the pipeline's ``engine.packages`` (its Maven
coordinate, ``DRIVER_ARTIFACTS`` lists them) or the cluster's libraries;
Debussy adds none, so the pipeline chooses the driver's version. A job whose
driver is missing fails with a message that says so.
"""

JDBC = {
    "mysql": (
        "com.mysql.cj.jdbc.Driver",
        "jdbc:mysql://{host}:{jdbc_port|port}/{database}{jdbc_options|}",
    ),
    "mssql": (
        "com.microsoft.sqlserver.jdbc.SQLServerDriver",
        "jdbc:sqlserver://{host}:{jdbc_port|port};databaseName={database}"
        "{jdbc_options|}",
    ),
    "postgresql": (
        "org.postgresql.Driver",
        "jdbc:postgresql://{host}:{jdbc_port|port}/{database}{jdbc_options|}",
    ),
    "sqlite": ("org.sqlite.JDBC", "jdbc:sqlite:{path}"),
    # Ingres, Actian X, Vector and the Actian Data Platform: the Data Access
    # Server's port (``jdbc_port``), not the Ingres Net port of ODBC (``port``).
    "ingres": (
        "com.ingres.jdbc.IngresDriver",
        "jdbc:ingres://{host}:{jdbc_port|27839}/{database}{jdbc_options|}",
    ),
}

#: The Maven ``group:artifact`` of each database's JDBC driver, to add to
#: ``engine.packages`` with a version, such as
#: ``com.ingres.jdbc:iijdbc:12.1-4.6.5``.
DRIVER_ARTIFACTS = {
    "mysql": "com.mysql:mysql-connector-j",
    "mssql": "com.microsoft.sqlserver:mssql-jdbc",
    "postgresql": "org.postgresql:postgresql",
    "sqlite": "org.xerial:sqlite-jdbc",
    "ingres": "com.ingres.jdbc:iijdbc",
}


def jdbc(database_type: str, hint: str = "") -> tuple[str, str]:
    """The JDBC driver and URL of ``database_type``.

    ``hint`` ends the error for an unknown type.
    """
    try:
        return JDBC[database_type]
    except KeyError:
        raise ValueError(
            f"The Spark engine has no JDBC driver for {database_type!r}; "
            f"expected one of {sorted(JDBC)}{hint}"
        ) from None
