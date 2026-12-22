"""The connections kept in Airflow.

For Debussy's operators: the Airflow hook of a connection (with the SQLAlchemy fallback
when its provider is missing), its settings in the pandas engine's form, and a secret URI
turned into a temporary Airflow connection for the duration of a task.

For the providers' functions a task runs: ``connection_reader``, which
``debussy.connections.orchestrated`` calls.
"""

import json
import os
from collections.abc import Callable
from contextlib import contextmanager
from importlib import import_module
from typing import Any
from uuid import uuid4

from airflow.sdk import BaseHook

from debussy.connections.orchestrated import SETTINGS
from debussy.registry.orchestrators import AIRFLOW_INTEGRATIONS

#: Airflow connection type -> the provider package with its hook.
PROVIDER_PACKAGES = {
    "mysql": "apache-airflow-providers-mysql",
    "postgres": "apache-airflow-providers-postgres",
    "sqlite": "apache-airflow-providers-sqlite",
    "mssql": "apache-airflow-providers-microsoft-mssql",
}


def database_hook(conn_id: str, log):
    """The Airflow hook of the connection ``conn_id``, or None.

    It is None, with a warning naming the package, when the provider of its type is not
    installed.
    """
    from airflow.sdk.exceptions import AirflowException

    conn = BaseHook.get_connection(conn_id)
    try:
        return conn.get_hook()
    except AirflowException as error:
        if "Unknown hook type" not in str(error):
            raise
    provider = PROVIDER_PACKAGES.get(conn.conn_type, "the Airflow provider")
    log.warning(
        "No Airflow hook for connection %s (type %s): %s is not installed. "
        "Using SQLAlchemy instead, as in local runs.",
        conn_id,
        conn.conn_type,
        provider,
    )
    return None


def connection_settings(conn_id: str) -> dict:
    """The Airflow connection ``conn_id`` as the settings the pandas engine takes.

    See ``debussy.connections``.
    """
    conn = BaseHook.get_connection(conn_id)
    settings = {
        "type": conn.conn_type,
        "host": conn.host,
        "port": conn.port,
        "user": conn.login,
        "password": conn.password,
        "database": conn.schema,
    }
    if conn.conn_type == "sqlite":
        # Airflow keeps the SQLite file in the host field.
        settings["path"] = conn.host
    settings = {k: v for k, v in settings.items() if v not in (None, "")}
    # The connection's extra holds the keys Airflow has no field for, such
    # as an Actian connection's driver or jdbc_port.
    for key, value in (conn.extra_dejson or {}).items():
        settings.setdefault(key, value)
    return settings


def connection_reader(kind: str) -> Callable[[str], Any] | None:
    """The function that reads a ``kind`` connection of Airflow by its id.

    An integration declares the kinds it reads in ``CONNECTIONS``; ``SETTINGS`` is any
    connection as plain settings.
    """
    if kind == SETTINGS:
        return connection_settings
    for module_name in AIRFLOW_INTEGRATIONS:
        readers = getattr(import_module(module_name), "CONNECTIONS", {})
        if kind in readers:
            return readers[kind]
    return None


def source_settings(connection: str, storage_conn_id) -> dict:
    """The settings of a source read without an Airflow hook.

    They come from the secret ``connection`` names, or from the Airflow connection of
    that id.
    """
    from debussy.connections import is_secret_uri
    from debussy.connections.secrets import read_secret

    if is_secret_uri(connection):
        return read_secret(connection, conn_id=storage_conn_id)
    return connection_settings(connection)


#: Database type (``source_type``, reverse ETL database) -> Airflow
#: connection type.
AIRFLOW_CONN_TYPES = {
    "mysql": "mysql",
    "mariadb": "mysql",
    "postgresql": "postgres",
    "postgres": "postgres",
    "mssql": "mssql",
    "sqlserver": "mssql",
    "sqlite": "sqlite",
}


def airflow_connection(source_type: str, settings: dict, database: str) -> dict:
    """The connection ``settings`` as an Airflow connection in JSON form.

    ``settings`` is a Debussy secret: ``url``, or ``host``, ``port``, ``user``,
    ``password``, ``database``, ``path``. The secret's ``type`` wins over
    ``source_type``, and ``database`` is the default database.
    """
    db_type = settings.get("type") or source_type
    try:
        conn_type = AIRFLOW_CONN_TYPES[db_type.lower()]
    except KeyError:
        raise ValueError(f"Unsupported database type {db_type!r}") from None
    if settings.get("url"):
        from sqlalchemy.engine import make_url

        url = make_url(settings["url"])
        parts = {
            "host": url.host,
            "port": url.port,
            "login": url.username,
            "password": url.password,
            "schema": url.database,
        }
        if conn_type == "sqlite":
            parts = {"host": url.database}
    elif conn_type == "sqlite":
        parts = {"host": settings.get("path") or database}
    else:
        port = settings.get("port")
        parts = {
            "host": settings.get("host"),
            "port": int(port) if port not in (None, "") else None,
            "login": settings.get("user"),
            "password": settings.get("password"),
            "schema": settings.get("database") or database,
        }
    parts = {k: v for k, v in parts.items() if v not in (None, "")}
    return {"conn_type": conn_type, **parts}


@contextmanager
def airflow_conn_id(connection: str, db_type: str, database: str, storage_conn_id):
    """The Airflow connection id of ``connection``.

    It also gives its settings when they come from a secret.

    ``connection`` is an Airflow connection id (Airflow's secrets backends
    apply), or a secret URI (a Secret Manager secret, ``env:`` or ``file:``,
    read with the credentials of ``storage_conn_id``). A secret becomes an Airflow
    connection for the duration of the ``with`` block, through an
    ``AIRFLOW_CONN_<ID>`` variable of the task's own process, so the
    provider's hook can use it; nothing is stored in Airflow.
    """
    from debussy.connections import is_secret_uri
    from debussy.connections.secrets import read_secret

    if not is_secret_uri(connection):
        yield connection, None
        return
    settings = read_secret(connection, conn_id=storage_conn_id)
    conn_id = f"debussy_{uuid4().hex}"
    variable = f"AIRFLOW_CONN_{conn_id.upper()}"
    os.environ[variable] = json.dumps(airflow_connection(db_type, settings, database))
    try:
        yield conn_id, settings
    finally:
        os.environ.pop(variable, None)
