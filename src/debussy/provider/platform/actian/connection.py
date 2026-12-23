"""Connections to Actian databases as DB-API connections, over ODBC or JDBC.

The databases are Ingres, Actian X, Vector and the Actian Data Platform.

The connection is a JSON object (``debussy.connections``), as for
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
``driver``         ``odbc`` or ``jdbc``; without it, ODBC when it is
                   installed here, else JDBC (``debussy.connections.drivers``)
``odbc_driver``    the ODBC driver's name (default ``Ingres``; the macOS client
                   names it ``Actian <instance id>``) or the path of its
                   library; also ``DEBUSSY__ACTIAN__ODBC_DRIVER``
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

from debussy.connections import read_only
from debussy.connections.drivers import Driver, DriverUnavailable
from debussy.connections.drivers import chosen as chosen_driver
from debussy.connections.drivers import connect as connect_with
from debussy.connections.jars import cached_jar

log = logging.getLogger(__name__)

DEFAULT_PORT = 27832
DEFAULT_JDBC_PORT = 27839
DEFAULT_ODBC_DRIVER = "Ingres"
JDBC_CLASS = "com.ingres.jdbc.IngresDriver"
#: The ``iijdbc`` release ``driver: jdbc`` downloads when no jar is given.
IIJDBC_VERSION = "12.1-4.6.5"
IIJDBC_URL = (
    "https://repo1.maven.org/maven2/com/ingres/jdbc/iijdbc/"
    f"{IIJDBC_VERSION}/iijdbc-{IIJDBC_VERSION}.jar"
)
#: The SHA-256 of that file: the download is deleted if it differs.
IIJDBC_SHA256 = "758f2aa36c1b9878450d8bbbe40292504ecffd4e3ca9c563f9d9091335737b4e"
ODBC_DRIVER_VARIABLE = "DEBUSSY__ACTIAN__ODBC_DRIVER"
JDBC_JAR_VARIABLE = "DEBUSSY__ACTIAN__JDBC_JAR"
#: Makes the session read-only, before the extraction query.
READ_ONLY_SESSION = "SET SESSION READ ONLY"


def _database(settings: dict, database: str | None) -> str:
    name = settings.get("database") or database
    if not name:
        raise ValueError("Actian connection: no database given")
    return name


def _required(settings: dict, key: str):
    if not settings.get(key):
        raise ValueError(f"Actian connection: {key} is required")
    return settings[key]


def odbc_driver_name(settings: dict) -> str:
    return (
        settings.get("odbc_driver")
        or os.environ.get(ODBC_DRIVER_VARIABLE)
        or DEFAULT_ODBC_DRIVER
    )


def odbc_string(settings: dict, database: str | None = None) -> str:
    """The ODBC connection string of ``settings``.

    It is a direct connection to ``host``'s Ingres Net port, with no vnode.
    """
    name = odbc_driver_name(settings)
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
    """The ``iijdbc`` jar.

    It is the connection's ``jar``, else ``DEBUSSY__ACTIAN__JDBC_JAR``, else the release
    ``IIJDBC_VERSION`` downloaded on first use.
    """
    own = settings.get("jar") or os.environ.get(JDBC_JAR_VARIABLE)
    if own:
        return os.path.expanduser(own)
    return cached_jar(IIJDBC_URL, IIJDBC_SHA256, "the Actian JDBC driver")


def _odbc_available(settings: dict) -> None:
    try:
        import pyodbc
    except ImportError as error:
        raise DriverUnavailable(
            f'pyodbc does not load ({error}): pip install "debussy[actian]"'
        ) from None
    name = odbc_driver_name(settings)
    if "/" not in name and name not in pyodbc.drivers():
        raise DriverUnavailable(
            f"no ODBC driver named {name!r} is installed (installed: "
            f"{pyodbc.drivers()}); install the Actian Client, or set "
            f'"odbc_driver" or {ODBC_DRIVER_VARIABLE}'
        )


#: SQLSTATEs of an ODBC driver that is registered but does not load.
ODBC_LOAD_ERRORS = ("IM002", "IM003", "IM004")


def _odbc_connect(settings: dict, database: str | None):
    import pyodbc

    try:
        return pyodbc.connect(odbc_string(settings, database), autocommit=False)
    except pyodbc.Error as error:
        state = str(error.args[0]) if error.args else ""
        if state in ODBC_LOAD_ERRORS or "Can't open lib" in str(error):
            raise DriverUnavailable(f"the ODBC driver does not load: {error}") from None
        raise


def _jdbc_available(settings: dict) -> None:
    try:
        import jpype
    except ImportError as error:
        raise DriverUnavailable(
            f'JPype does not load ({error}): pip install "debussy[actian-jdbc]"'
        ) from None
    if jpype.isJVMStarted():
        return
    try:
        jpype.getDefaultJVMPath()
    except Exception as error:  # JVMNotFoundException and others
        raise DriverUnavailable(
            f"no Java runtime found ({error}): install Java 17 or 21, or set JAVA_HOME"
        ) from None


def _jdbc_connect(settings: dict, database: str | None):
    """A DB-API connection over JDBC, with JPype's ``dbapi2``.

    The JVM starts once per process, with the ``iijdbc`` jar on its classpath and in
    UTC: JDBC returns a ``TIMESTAMP WITH TIME ZONE`` in the JVM's time zone and without
    it, and the engines take such a value as UTC.
    """
    import jpype
    import jpype.dbapi2

    if not jpype.isJVMStarted():
        jpype.startJVM("-Duser.timezone=UTC", classpath=[jdbc_jar(settings)])
    driver_args = {}
    if settings.get("user"):
        driver_args["user"] = settings["user"]
    if settings.get("password"):
        driver_args["password"] = settings["password"]
    return jpype.dbapi2.connect(
        jdbc_url(settings, database), driver=JDBC_CLASS, driver_args=driver_args
    )


#: The drivers in order of preference, for connections that name none.
DRIVERS = (
    Driver("odbc", _odbc_available, _odbc_connect),
    Driver("jdbc", _jdbc_available, _jdbc_connect),
)


def driver_of(settings: dict) -> str | None:
    """The driver the connection names, or ``None`` (the fallback picks)."""
    driver = chosen_driver("Actian", DRIVERS, settings)
    return driver.name if driver else None


def connect(settings: dict, database: str | None = None):
    """A DB-API connection to the database of ``settings``.

    It uses its ``driver``, else ODBC when it is installed here, else JDBC.
    """
    return connect_with("Actian", DRIVERS, settings, database)


def make_read_only(cursor, settings: dict) -> None:
    """Make the session of ``cursor`` read-only, unless ``settings`` ask not to."""
    if read_only(settings):
        cursor.execute(READ_ONLY_SESSION)
    else:
        log.warning(
            "read_only is off: the extraction query runs in a session "
            "that can write to the source"
        )


def open_source(settings: dict, database: str | None):
    """A DB-API connection to a source, with a read-only session."""
    connection = connect(settings, database)
    try:
        cursor = connection.cursor()
        try:
            make_read_only(cursor, settings)
        finally:
            cursor.close()
    except Exception:
        connection.close()
        raise
    return connection


def read_query(settings: dict, database: str | None, query: str):
    """The result of ``query`` as a DataFrame with Arrow types.

    It is read as the pandas engine reads the other sources
    (``debussy.engine.pandas.rdbms``).

    The session is read-only (``SET SESSION READ ONLY``), so a statement that
    writes fails. ``read_only: false`` in the connection turns that off, with a
    warning on every run.
    """
    import pandas as pd

    connection = connect(settings, database)
    try:
        cursor = connection.cursor()
        try:
            make_read_only(cursor, settings)
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            rows = [tuple(row) for row in cursor.fetchall()]
        finally:
            cursor.close()
    finally:
        connection.close()
    frame = pd.DataFrame.from_records(rows, columns=columns)
    return frame.convert_dtypes(dtype_backend="pyarrow")
