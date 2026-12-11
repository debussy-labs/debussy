"""The JDBC driver and URL of each database the Spark engine reads (the RDBMS
ingestion) and writes (the reverse ETL). The jobs fill ``{host}``,
``{port}``, ``{database}``, ``{path}`` and, for Ingres, ``{jdbc_port}``
(default 27839) and ``{jdbc_options}`` (default empty) from the staged
credentials.

The driver's jar comes with the pipeline's ``engine.packages`` (its Maven
coordinate, ``DRIVER_ARTIFACTS`` lists them) or the cluster's libraries;
Debussy adds none, so the pipeline chooses the driver's version. A job whose
driver is missing fails with a message that says so.
"""

JDBC = {
    "mysql": ("com.mysql.cj.jdbc.Driver", "jdbc:mysql://{host}:{port}/{database}"),
    "mssql": (
        "com.microsoft.sqlserver.jdbc.SQLServerDriver",
        "jdbc:sqlserver://{host}:{port};databaseName={database}",
    ),
    "postgresql": (
        "org.postgresql.Driver",
        "jdbc:postgresql://{host}:{port}/{database}",
    ),
    "sqlite": ("org.sqlite.JDBC", "jdbc:sqlite:{path}"),
    # Ingres, Actian X, Vector and the Actian Data Platform: the Data Access
    # Server's port, not the Ingres Net port of ODBC.
    "ingres": (
        "com.ingres.jdbc.IngresDriver",
        "jdbc:ingres://{host}:{jdbc_port}/{database}{jdbc_options}",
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
    """The JDBC driver and URL of ``database_type``. ``hint`` ends the error
    for an unknown type."""
    try:
        return JDBC[database_type]
    except KeyError:
        raise ValueError(
            f"The Spark engine has no JDBC driver for {database_type!r}; "
            f"expected one of {sorted(JDBC)}{hint}"
        ) from None
