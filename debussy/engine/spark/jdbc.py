"""The JDBC driver and URL of each database the Spark engine reads (the RDBMS
ingestion) and writes (the reverse ETL). The jobs fill ``{host}``,
``{port}``, ``{database}`` and ``{path}`` from the staged credentials. The
driver's jar comes with the job's ``packages`` (or the cluster's libraries).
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
