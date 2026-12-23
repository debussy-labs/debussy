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
from typing import Any
from uuid import uuid4

from airflow.sdk import BaseHook

from debussy.connections.orchestrated import SETTINGS
from debussy.registry.orchestrators import airflow_declarations, airflow_declared
from debussy.routing import database as databases


def _provider_package(conn_type: str | None) -> str:
    """The Airflow provider package with the hook of a database's ``conn_type``."""
    for declared_type, module in airflow_declarations(
        "DATABASE_CONNECTION_TYPES"
    ).values():
        if declared_type == conn_type:
            return module.PROVIDER_PACKAGE
    return "the Airflow provider"


def _entry(conn_type: str | None):
    """The database's entry of an Airflow ``conn_type``, or ``None``.

    Airflow's types are among the names the databases have (``debussy.routing.database``).
    """
    return databases.find(conn_type or "")


def database_hook(conn_id: str, log, schema: str | None = None):
    """The Airflow hook of the connection ``conn_id``, or None.

    It is None, with a warning naming the package, when the provider of its type is not
    installed. It is also None for a table of ``schema`` in a database without schemas,
    such as SQLite: the pandas engine makes the schema exist
    (``debussy.engine.pandas.reverse_etl.attach_schema``), which the hook cannot.
    """
    from airflow.sdk.exceptions import AirflowException

    conn = BaseHook.get_connection(conn_id)
    try:
        hook = conn.get_hook()
    except AirflowException as error:
        if "Unknown hook type" not in str(error):
            raise
    else:
        entry = _entry(getattr(hook, "conn_type", None))
        return None if schema and hasattr(entry, "attach_schema") else hook
    log.warning(
        "No Airflow hook for connection %s (type %s): %s is not installed. "
        "Using SQLAlchemy instead, as in local runs.",
        conn_id,
        conn.conn_type,
        _provider_package(conn.conn_type),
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
    if getattr(_entry(conn.conn_type), "IS_FILE", False):
        # Airflow keeps the path of a database file in the host field.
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
    return airflow_declared("CONNECTIONS").get(kind)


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


def airflow_connection(source_type: str, settings: dict, database: str) -> dict:
    """The connection ``settings`` as an Airflow connection in JSON form.

    ``settings`` is a Debussy secret: ``url``, or ``host``, ``port``, ``user``,
    ``password``, ``database``, ``path``. The secret's ``type`` wins over
    ``source_type``, and ``database`` is the default database.
    """
    db_type = settings.get("type") or source_type
    database_name = databases.names().get(db_type.lower())
    conn_type = airflow_declared("DATABASE_CONNECTION_TYPES").get(database_name)
    if conn_type is None:
        raise ValueError(f"Unsupported database type {db_type!r}")
    is_file = getattr(databases.find(db_type), "IS_FILE", False)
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
        if is_file:
            parts = {"host": url.database}
    elif is_file:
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
