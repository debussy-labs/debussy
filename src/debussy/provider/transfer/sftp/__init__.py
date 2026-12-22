r"""Upload a file to an SFTP server with paramiko (extra ``sftp``).

The connection settings are the ones of Airflow's SSH connections, as a JSON
object (``debussy.connections``): ``host``, ``port`` (22),
``user``, ``password``, and optionally ``private_key`` (the key's text),
``private_key_passphrase``, ``key_file`` (a path) and ``no_host_key_check``
(true to accept unknown hosts; by default the host must be in the system's
known hosts). For example::

    DEBUSSY__CONNECTION__MY_SFTP='{"host": "sftp.example.com", "user": "etl",
    "private_key": "-----BEGIN OPENSSH PRIVATE KEY-----\n..."}'
"""

import io
import logging
import posixpath

log = logging.getLogger(__name__)

#: ``storage.to_storage`` destination type -> the function that copies a file
#: there on local runs (``debussy.routing.storage.copy_file``).
STORAGE_DESTINATIONS = {"sftp": "debussy.provider.transfer.sftp:copy_to"}

#: Top-level module -> the extra that installs it (``debussy.registry.providers.missing_extra``).
EXTRAS = {"paramiko": "sftp"}


def _true(value) -> bool:
    return str(value).lower() in ("true", "1", "yes")


def _private_key(text: str, passphrase: str | None):
    import paramiko

    errors = []
    for key_class in (paramiko.Ed25519Key, paramiko.ECDSAKey, paramiko.RSAKey):
        try:
            return key_class.from_private_key(io.StringIO(text), password=passphrase)
        except paramiko.SSHException as error:
            errors.append(error)
    raise ValueError(f"Unsupported private key: {errors[-1]}")


def connect(settings: dict):
    """An open ``paramiko.SSHClient`` for the connection ``settings``."""
    import paramiko

    client = paramiko.SSHClient()
    if _true(settings.get("no_host_key_check", False)):
        log.warning(
            "no_host_key_check is on: the server's host key is accepted without "
            "verification, so the connection can be intercepted"
        )
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    else:
        client.load_system_host_keys()
    passphrase = settings.get("private_key_passphrase")
    key = None
    if settings.get("private_key"):
        key = _private_key(settings["private_key"], passphrase)
    port = settings.get("port")
    client.connect(
        hostname=settings["host"],
        port=int(port) if port not in (None, "") else 22,
        username=settings.get("user"),
        password=settings.get("password"),
        pkey=key,
        key_filename=settings.get("key_file"),
        passphrase=passphrase,
    )
    return client


def _make_dirs(sftp, directory: str) -> None:
    """Create ``directory`` and its parents, like ``mkdir -p``."""
    path = "/" if directory.startswith("/") else ""
    for part in [p for p in directory.split("/") if p]:
        path = posixpath.join(path, part) if path else part
        try:
            sftp.stat(path)
        except OSError:
            sftp.mkdir(path)


def upload(settings: dict, directory: str, file_name: str, data: bytes) -> str:
    """Write ``data`` as ``<directory>/<file_name>`` on the server.

    It creates the folders. Returns the remote path.
    """
    remote_path = posixpath.join(directory, file_name) if directory else file_name
    log.info("Uploading %s over SFTP", remote_path)
    client = connect(settings)
    try:
        with client.open_sftp() as sftp:
            if directory:
                _make_dirs(sftp, directory)
            sftp.putfo(io.BytesIO(data), remote_path)
    finally:
        client.close()
    return remote_path


def copy_to(
    source_uri: str,
    destination_uri: str,
    destination_connection_id: str | None,
    storage_conn_id: str | None,
) -> str:
    """``storage.to_storage`` to SFTP.

    ``destination_uri`` is the remote folder, the file keeps its name, and
    ``destination_connection_id`` is the SFTP connection
    (``debussy.connections``).
    """
    from debussy.connections import resolve_connection
    from debussy.routing.storage import read_file

    data = read_file(source_uri, conn_id=storage_conn_id)
    settings = resolve_connection(
        destination_connection_id, storage_conn_id=storage_conn_id
    )
    file_name = posixpath.basename(source_uri.rstrip("/"))
    return upload(settings, destination_uri, file_name, data)
