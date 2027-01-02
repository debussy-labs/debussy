"""Find a connection's settings, whatever runs the pipeline.

A pipeline names a connection in one of two ways:

* A secret URI (``env:<VARIABLE>``, ``file:<path>`` or a prefix a provider
  declares in ``SECRET_STORES``, such as ``projects/<project>/secrets/<name>``;
  see ``debussy.connections.secrets``), which holds the connection as
  a JSON object.
* A bare connection id, such as ``mysql_dev``: the JSON object in the
  environment variable ``DEBUSSY__CONNECTION__<ID>`` (the id in upper case,
  with ``-`` and ``.`` as ``_``). For example
  ``DEBUSSY__CONNECTION__MYSQL_DEV='{"type": "mysql", "host": "db", ...}'``.
  Without the variable, it is the connection that the user saved on the machine
  (``debussy.connections.saved``).

This is how plain Python functions find a connection. On Airflow, the
actions are operators that read Airflow connections with the providers' hooks.

Either way the result is a dict with the keys the secrets use: ``url`` (a
SQLAlchemy URL), or ``type``, ``host``, ``port``, ``user``, ``password``,
``database``, plus any other keys.
"""

import json
import os

from debussy.connections import saved
from debussy.connections.secrets import read_secret
from debussy.registry.providers import declared

#: The secret URI prefixes every run knows; providers add theirs
#: (``SECRET_STORES``).
SECRET_PREFIXES = ("env:", "file:")
VARIABLE_PREFIX = "DEBUSSY__CONNECTION__"


def is_secret_uri(connection: str) -> bool:
    """Whether ``connection`` is a secret URI rather than a connection id."""
    return connection.startswith((*SECRET_PREFIXES, *declared("SECRET_STORES")))


def variable_name(conn_id: str) -> str:
    """The environment variable that holds ``conn_id`` outside Airflow."""
    return VARIABLE_PREFIX + conn_id.upper().replace("-", "_").replace(".", "_")


def saved_name(conn_id: str) -> str:
    """The name of ``conn_id`` among the saved connections.

    Two ids with one variable are one connection there too.
    """
    return variable_name(conn_id).removeprefix(VARIABLE_PREFIX).lower()


def read_only(settings: dict) -> bool:
    """Whether the connection ``settings`` ask for a read-only session: the default.

    Only ``read_only: false`` (or ``"false"``, ``"0"``, ``"no"``, ``"off"``) turns it
    off.
    """
    return str(settings.get("read_only", True)).strip().lower() not in (
        "false",
        "0",
        "no",
        "off",
    )


def resolve_connection(connection: str, storage_conn_id: str | None = None) -> dict:
    """The settings of ``connection``, a secret URI or a connection id.

    ``storage_conn_id`` selects the credentials of secrets kept in Google Cloud.
    """
    if not connection:
        raise ValueError("No connection given")
    if is_secret_uri(connection):
        return read_secret(connection, conn_id=storage_conn_id)
    variable = variable_name(connection)
    raw = os.environ.get(variable)
    if raw is None:
        kept = saved.load(saved_name(connection))
        if kept is not None:
            return kept
        raise ValueError(
            f"Connection {connection!r} is not set: set {variable} to a JSON "
            "object, save it on this machine (debussy connection add), or name the "
            "connection with a secret URI (env:, file: or a provider's secret store)"
        )
    try:
        data = json.loads(raw)
    except ValueError:
        raise ValueError(f"{variable} is not JSON") from None
    if not isinstance(data, dict):
        raise ValueError(f"{variable} must be a JSON object")
    return data
