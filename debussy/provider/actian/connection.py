"""Connections to Actian databases (Ingres, Actian X, Vector, the Actian Data
Platform) as DB-API connections, over ODBC or JDBC.

The connection is a JSON object (``debussy.provider.connections``), as for
every source:

=================  ==============================================================
Key                Meaning
=================  ==============================================================
``host``           the server
``port``           the Ingres Net port, for ODBC (default ``27832``)
``jdbc_port``      the Data Access Server port, for JDBC and Spark (default ``27839``)
``database``       the database (default: the pipeline's ``source.name``)
``user``           the user
``password``       the password
``driver``         ``odbc`` (default) or ``jdbc``
``odbc_driver``    the ODBC driver's name (default ``Ingres``; the macOS client
                   names it ``Actian <instance id>``); also
                   ``DEBUSSY__ACTIAN__ODBC_DRIVER``
``odbc_options``   more ``key=value`` pairs for the ODBC connection string,
                   such as ``{"encrypt": "on"}``
``jdbc_options``   attributes appended to the JDBC URL, such as
                   ``;encryption=on``
``jar``            the ``iijdbc`` jar to use with ``driver: jdbc``; also
                   ``DEBUSSY__ACTIAN__JDBC_JAR``. Default: version
                   ``IIJDBC_VERSION``, downloaded once from Maven Central into
                   the local home's ``cache/jars``
=================  ==============================================================

The default ports are those of instance ``VW``, the one of the Actian Data
Platform and Vector. An Ingres installation with instance ``II`` listens on
``21064`` (Ingres Net) and ``21071`` (Data Access Server).

For example::

    DEBUSSY__CONNECTION__INGRES='{"host": "localhost", "user": "ingres",
    "password": "...", "database": "demodb", "driver": "jdbc"}'
"""

import logging
import os
import urllib.request
from pathlib import Path

from debussy.core.local import local_home

log = logging.getLogger(__name__)

DEFAULT_PORT = 27832
DEFAULT_JDBC_PORT = 27839
DEFAULT_ODBC_DRIVER = "Ingres"
DRIVERS = ("odbc", "jdbc")
JDBC_CLASS = "com.ingres.jdbc.IngresDriver"
#: The ``iijdbc`` release ``driver: jdbc`` downloads when no jar is given.
IIJDBC_VERSION = "12.1-4.6.5"
IIJDBC_URL = (
    "https://repo1.maven.org/maven2/com/ingres/jdbc/iijdbc/"
    f"{IIJDBC_VERSION}/iijdbc-{IIJDBC_VERSION}.jar"
)
ODBC_DRIVER_VARIABLE = "DEBUSSY__ACTIAN__ODBC_DRIVER"
JDBC_JAR_VARIABLE = "DEBUSSY__ACTIAN__JDBC_JAR"


def driver_of(settings: dict) -> str:
    driver = str(settings.get("driver") or "odbc").lower()
    if driver not in DRIVERS:
        raise ValueError(
            f"Actian connection: unknown driver {driver!r}; expected one of "
            f"{list(DRIVERS)}"
        )
    return driver


def _database(settings: dict, database: str | None) -> str:
    name = settings.get("database") or database
    if not name:
        raise ValueError("Actian connection: no database given")
    return name


def _required(settings: dict, key: str):
    if not settings.get(key):
        raise ValueError(f"Actian connection: {key} is required")
    return settings[key]


def odbc_string(settings: dict, database: str | None = None) -> str:
    """The ODBC connection string of ``settings``: a direct connection to
    ``host``'s Ingres Net port, with no vnode."""
    name = (
        settings.get("odbc_driver")
        or os.environ.get(ODBC_DRIVER_VARIABLE)
        or DEFAULT_ODBC_DRIVER
    )
    host = _required(settings, "host")
    port = settings.get("port") or DEFAULT_PORT
    parts = {
        "DRIVER": f"{{{name}}}",
        "SERVERTYPE": "INGRES",
        "SERVER": f"@{host},tcp_ip,{port}",
        "DATABASE": _database(settings, database),
    }
    if settings.get("user"):
        parts["UID"] = settings["user"]
    if settings.get("password"):
        parts["PWD"] = settings["password"]
    parts.update(settings.get("odbc_options") or {})
    return ";".join(f"{key}={value}" for key, value in parts.items())


def jdbc_url(settings: dict, database: str | None = None) -> str:
    """The JDBC URL of ``settings``: ``host``'s Data Access Server."""
    host = _required(settings, "host")
    port = settings.get("jdbc_port") or DEFAULT_JDBC_PORT
    options = settings.get("jdbc_options") or ""
    return f"jdbc:ingres://{host}:{port}/{_database(settings, database)}{options}"


def jdbc_jar(settings: dict) -> str:
    """The ``iijdbc`` jar: the connection's ``jar``, else
    ``DEBUSSY__ACTIAN__JDBC_JAR``, else the release ``IIJDBC_VERSION``
    downloaded on first use."""
    own = settings.get("jar") or os.environ.get(JDBC_JAR_VARIABLE)
    if own:
        return os.path.expanduser(own)
    path = local_home() / "cache" / "jars" / Path(IIJDBC_URL).name
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        log.info("Downloading the Actian JDBC driver: %s", IIJDBC_URL)
        partial = path.with_suffix(".part")
        urllib.request.urlretrieve(IIJDBC_URL, partial)
        partial.replace(path)
    return str(path)


def connect(settings: dict, database: str | None = None):
    """A DB-API connection to the database of ``settings``."""
    if driver_of(settings) == "jdbc":
        return _jdbc_connect(settings, database)
    import pyodbc

    return pyodbc.connect(odbc_string(settings, database), autocommit=False)


def _jdbc_connect(settings: dict, database: str | None):
    """A DB-API connection over JDBC, with JPype's ``dbapi2``. The JVM starts
    once per process, with the ``iijdbc`` jar on its classpath."""
    import jpype
    import jpype.dbapi2

    if not jpype.isJVMStarted():
        jpype.startJVM(classpath=[jdbc_jar(settings)])
    driver_args = {}
    if settings.get("user"):
        driver_args["user"] = settings["user"]
    if settings.get("password"):
        driver_args["password"] = settings["password"]
    return jpype.dbapi2.connect(
        jdbc_url(settings, database), driver=JDBC_CLASS, driver_args=driver_args
    )


def read_query(settings: dict, database: str | None, query: str):
    """The result of ``query`` as a DataFrame with Arrow types, as the pandas
    engine reads the other sources (``debussy.engine.pandas.rdbms``)."""
    import pandas as pd

    connection = connect(settings, database)
    try:
        cursor = connection.cursor()
        try:
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            rows = [tuple(row) for row in cursor.fetchall()]
        finally:
            cursor.close()
    finally:
        connection.close()
    frame = pd.DataFrame.from_records(rows, columns=columns)
    return frame.convert_dtypes(dtype_backend="pyarrow")
