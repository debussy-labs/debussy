"""Azure Data Lake Storage Gen2: read, write, list and copy files.

It also replaces the files under a folder, and has the containers of ``debussy env``
(``debussy.routing``). URIs are
``abfss://<container>@<account>.dfs.core.windows.net/<path>``; a "bucket" is
``<container>@<account>.dfs.core.windows.net``.
"""

import logging

from debussy.provider.cloud.azure.credentials import service_client
from debussy.provider.cloud.azure.uris import split
from debussy.routing.storage import glob_regex

log = logging.getLogger(__name__)


def _file_system(uri: str, conn_id: str | None):
    account, container, path = split(uri)
    client = service_client(account, conn_id).get_file_system_client(container)
    return client, path


def _base(uri: str) -> str:
    return uri.split("://", 1)[0] + "://" + uri.split("://", 1)[1].split("/", 1)[0]


def _file(uri: str, conn_id: str | None):
    file_system, path = _file_system(uri, conn_id)
    if not path or path.endswith("/"):
        raise ValueError(f"{uri} names a folder, not a file")
    return file_system.get_file_client(path)


def download(uri: str, conn_id: str | None = None) -> bytes:
    """The bytes of the file at ``uri``."""
    log.info("Downloading %s", uri)
    return _file(uri, conn_id).download_file().readall()


def download_to_file(uri: str, local_path: str, conn_id: str | None = None) -> None:
    """Download the file at ``uri`` to ``local_path``.

    It does so without holding it in memory.
    """
    log.info("Downloading %s", uri)
    with open(local_path, "wb") as file:
        _file(uri, conn_id).download_file().readinto(file)


def list_objects(pattern: str, conn_id: str | None = None) -> list[str]:
    """The URIs of the files matching ``<folder>/<glob>``, sorted.

    ``*`` is in the file name.
    """
    file_system, glob = _file_system(pattern, conn_id)
    folder = glob.rsplit("/", 1)[0] if "/" in glob else None
    matcher = glob_regex(glob)
    base = _base(pattern)
    paths = file_system.get_paths(path=folder, recursive=False)
    return sorted(
        f"{base}/{item.name}"
        for item in paths
        if not item.is_directory and matcher.fullmatch(item.name)
    )


def _delete_folder(file_system, path: str) -> None:
    directory = file_system.get_directory_client(path)
    if directory.exists():
        directory.delete_directory()


def replace_prefix(
    uri: str, file_name: str, data: bytes, conn_id: str | None = None
) -> str:
    """Delete the folder ``uri`` and write ``data`` as ``<folder>/<file_name>``.

    Returns the new file's URI.
    """
    uri = uri.strip().rstrip("/")
    file_system, path = _file_system(uri, conn_id)
    if path:
        _delete_folder(file_system, path)
    name = f"{path}/{file_name}" if path else file_name
    file_system.get_file_client(name).upload_data(data, overwrite=True)
    return f"{_base(uri)}/{name}"


def delete_prefix(uri: str, conn_id: str | None = None) -> None:
    """Delete the folder ``uri``."""
    file_system, path = _file_system(uri.strip().rstrip("/"), conn_id)
    if not path:
        raise ValueError(f"{uri} names a whole container: refusing to empty it")
    _delete_folder(file_system, path)


def upload(uri: str, data: bytes, conn_id: str | None = None) -> str:
    """Write ``data`` to the file at ``uri``.

    A URI ending in ``/`` creates the folder instead (``debussy env create``'s folder
    markers).
    """
    file_system, path = _file_system(uri, conn_id)
    if path.endswith("/"):
        file_system.get_directory_client(path.rstrip("/")).create_directory()
        return uri
    log.info("Uploading %s", uri)
    file_system.get_file_client(path).upload_data(data, overwrite=True)
    return uri


def _container(bucket: str, conn_id: str | None):
    """The file system client of the bucket ``<container>@<account host>``."""
    return _file_system(f"abfss://{bucket}/", conn_id)[0]


def bucket_exists(bucket: str, connection_id: str | None = None) -> bool:
    """Whether the container exists (``debussy env check``)."""
    return _container(bucket, connection_id).exists()


def create_bucket(
    bucket: str,
    connection_id: str | None = None,
    location: str | None = None,
    project: str | None = None,
) -> str:
    """Create the container in its storage account (``debussy env create``).

    The account sets the location. Returns its URI.
    """
    _container(bucket, connection_id).create_file_system()
    log.info("Created container abfss://%s", bucket)
    return f"abfss://{bucket}"


def object_exists(uri: str, connection_id: str | None = None) -> bool:
    """Whether the file (or, for a URI ending in ``/``, the folder) exists."""
    file_system, path = _file_system(uri, connection_id)
    if path.endswith("/"):
        return file_system.get_directory_client(path.rstrip("/")).exists()
    return file_system.get_file_client(path).exists()


def copy_to(
    source_uri: str,
    destination_uri: str,
    destination_connection_id: str | None,
    storage_conn_id: str | None,
) -> str:
    """``storage.to_storage`` to ADLS Gen2 (``adls``).

    ``destination_uri`` is an ``abfss://`` folder, and the file keeps its name. The file
    is read with ``storage_conn_id`` (the source's connection) and written with
    ``destination_connection_id``. With a storage root set, both URIs are files under
    it.
    """
    from debussy.registry.providers import local
    from debussy.routing.storage import read_file, write_file

    if not destination_uri.startswith(("abfs://", "abfss://")):
        raise ValueError(
            f"An adls destination is an abfss:// folder, got {destination_uri!r}"
        )
    file_name = source_uri.rstrip("/").rsplit("/", 1)[-1]
    destination = local().local_uri(f"{destination_uri.rstrip('/')}/{file_name}")
    data = read_file(local().local_uri(source_uri), storage_conn_id)
    if "://" not in destination:
        return write_file(destination, data)
    return upload(destination, data, destination_connection_id)
