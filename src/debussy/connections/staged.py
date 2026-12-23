"""Credentials staged for a job that runs elsewhere, such as a Spark job.

A job on a cluster cannot read the orchestrator's connections, and a secret
passed in the job's arguments would show in its definition (the cloud's
console, API and logs). So the orchestrator resolves the connection, writes
it as a JSON file under the environment's staging bucket, gives the job only
the file's URI, and deletes the folder after the job, whatever its outcome.
These are the ``credentials.stage`` and ``credentials.delete`` actions.

The folder is ``{staging_bucket}/debussy/credentials/{dag_id}/{run_id}/
{movement}/`` (``folder_uri``) and the file ``<token>.json``, with a random
token per try: its name cannot be guessed before it exists, and a retry
replaces the files of earlier tries. Who can read it is the bucket's access
control; keep the staging bucket private to the pipeline's service accounts.
``debussy env create`` adds a lifecycle rule that deletes what a failed
cleanup leaves after one day (``debussy.routing.resources``).

The file holds the connection's settings (``debussy.connections``):
``host``, ``port``, ``user``, ``password``, ``database``, ``path``... A
``url`` is split into those parts, since a JDBC job builds its own URL.
"""

import json
import secrets

from debussy.connections import resolve_connection
from debussy.core.contracts.actions.credentials import CREDENTIALS_FOLDER
from debussy.routing import rdbms as rdbms_routing
from debussy.routing import storage


def folder_uri(staging_bucket: str, dag_id: str, run_id: str, movement: str) -> str:
    """The folder of a movement's staged credentials.

    ``run_id`` may be a template; ``:`` and ``+``, which some storages refuse, become
    ``-``.
    """
    return (
        f"{staging_bucket.rstrip('/')}/{CREDENTIALS_FOLDER}/{dag_id}/"
        f"{run_id}/{movement}"
    )


#: The run id of the current run, as a template safe in a storage path.
RUN_ID_TEMPLATE = "{{ run_id | replace(':', '-') | replace('+', '-') }}"


def job_settings(settings: dict, database: str | None = None) -> dict:
    """``settings`` as a job reads them.

    A ``url`` is split into ``host``, ``port``, ``user``, ``password`` and ``database``,
    the database defaulting to ``database``, and empty values are left out.
    """
    settings = dict(settings)
    url = settings.pop("url", None)
    if url:
        from sqlalchemy.engine import make_url

        parsed = make_url(url)
        settings = {
            "host": parsed.host,
            "port": parsed.port,
            "user": parsed.username,
            "password": parsed.password,
            "database": parsed.database,
            **settings,
        }
        if getattr(rdbms_routing.find(parsed.get_backend_name()), "IS_FILE", False):
            settings.setdefault("path", parsed.database)
    if database:
        settings.setdefault("database", database)
    return {key: value for key, value in settings.items() if value not in (None, "")}


def credentials_file(settings: dict, database: str | None = None) -> tuple[str, bytes]:
    """The name and content of a staged credentials file."""
    data = json.dumps(job_settings(settings, database)).encode()
    return f"{secrets.token_hex(16)}.json", data


def stage(
    connection: str,
    folder_uri: str,
    database: str | None = None,
    storage_conn_id: str | None = None,
) -> str:
    """Resolve ``connection`` and write it under ``folder_uri``.

    ``connection`` is a secret URI or a connection id. It replaces the files of earlier
    tries. Returns the file's URI. ``storage_conn_id`` writes the file and reads secrets
    kept in Google Cloud.
    """
    settings = resolve_connection(connection, storage_conn_id=storage_conn_id)
    name, data = credentials_file(settings, database)
    return storage.replace_directory(folder_uri, name, data, conn_id=storage_conn_id)


def delete(folder_uri: str, storage_conn_id: str | None = None) -> None:
    """Delete the staged credentials under ``folder_uri``."""
    storage.delete_directory(folder_uri, conn_id=storage_conn_id)
