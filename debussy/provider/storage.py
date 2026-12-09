"""Read and write files, wherever the storage is.

A storage URI is a local path (or ``file://<path>``), or a cloud URI:
``gs://<bucket>/<path>`` (``debussy.provider.gcp.storage``, extra ``gcp``).
A provider adds its scheme to ``replace_directory``. With a storage root
set (``debussy.provider.nocloud``), ``gs://`` URIs are written under that
directory instead.

``copy_file`` is the local implementation of the ``storage.to_storage``
action: it copies a file to Cloud Storage, a local path or an SFTP server
(``debussy.provider.sftp``).
"""

import os
import shutil
from pathlib import Path

from debussy.provider.nocloud import local_uri


def replace_directory(
    uri: str, file_name: str, data: bytes, conn_id: str | None = None
) -> str:
    """Replace the files under the directory ``uri`` with one file,
    ``file_name``, holding ``data``. Returns the file's URI or path.
    ``conn_id`` selects the provider's credentials, for cloud storage."""
    uri = local_uri(uri.strip().rstrip("/"))
    if uri.startswith("gs://"):
        from debussy.provider.gcp import storage

        return storage.replace_prefix(uri, file_name, data, gcp_conn_id=conn_id)
    if uri.startswith("file://"):
        uri = uri[len("file://") :]
    elif "://" in uri:
        raise ValueError(f"Unsupported storage {uri!r}: use gs:// or a local path")
    directory = Path(uri)
    if directory.exists():
        shutil.rmtree(directory)
    directory.mkdir(parents=True)
    path = directory / file_name
    path.write_bytes(data)
    return str(path)


def delete_directory(uri: str, conn_id: str | None = None) -> None:
    """Delete the files under the directory ``uri``. A missing directory is
    not an error."""
    uri = local_uri(uri.strip().rstrip("/"))
    if uri.startswith("gs://"):
        from debussy.provider.gcp import storage

        storage.delete_prefix(uri, gcp_conn_id=conn_id)
        return
    directory = _local_path(uri)
    if directory.exists():
        shutil.rmtree(directory)


def read_file(uri: str, conn_id: str | None = None) -> bytes:
    """The bytes of the file at ``uri``. ``conn_id`` selects the provider's
    credentials, for cloud storage."""
    uri = local_uri(uri.strip())
    if uri.startswith("gs://"):
        from debussy.provider.gcp import storage

        return storage.download(uri, gcp_conn_id=conn_id)
    if uri.startswith("file://"):
        uri = uri[len("file://") :]
    elif "://" in uri:
        raise ValueError(f"Unsupported storage {uri!r}: use gs:// or a local path")
    return Path(uri).read_bytes()


def list_files(pattern: str, conn_id: str | None = None) -> list[str]:
    """The files matching ``pattern``, sorted: a path or URI whose file name
    may hold ``*`` (``part-*.parquet``). A pattern without ``*`` lists the
    file itself, if it exists. ``conn_id`` selects the provider's credentials,
    for cloud storage."""
    pattern = local_uri(pattern.strip())
    if pattern.startswith("gs://"):
        from debussy.provider.gcp import storage

        return storage.list_objects(pattern, gcp_conn_id=conn_id)
    path = _local_path(pattern)
    return sorted(str(match) for match in path.parent.glob(path.name))


def download_file(uri: str, local_path: str, conn_id: str | None = None) -> None:
    """Copy the file at ``uri`` to ``local_path``, without holding it in
    memory. ``conn_id`` selects the provider's credentials, for cloud
    storage."""
    uri = local_uri(uri.strip())
    if uri.startswith("gs://"):
        from debussy.provider.gcp import storage

        storage.download_to_file(uri, local_path, gcp_conn_id=conn_id)
        return
    shutil.copyfile(_local_path(uri), local_path)


def _local_path(uri: str) -> Path:
    if uri.startswith("file://"):
        uri = uri[len("file://") :]
    elif "://" in uri:
        raise ValueError(f"Unsupported storage {uri!r}: use gs:// or a local path")
    return Path(uri)


def write_file(uri: str, data: bytes, conn_id: str | None = None) -> str:
    """Write ``data`` to the file at ``uri``, creating its folders. Returns
    the file's URI or path."""
    uri = local_uri(uri.strip())
    if uri.startswith("gs://"):
        from debussy.provider.gcp import storage

        return storage.upload(uri, data, gcp_conn_id=conn_id)
    path = _local_path(uri)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return str(path)


def copy_file(
    source_uri: str,
    destination_uri: str,
    destination_type: str = "gcs",
    destination_connection_id: str | None = None,
    gcp_conn_id: str | None = None,
) -> str:
    """Copy the file at ``source_uri`` to ``destination_uri``. Returns where
    it went.

    * ``gcs``: ``destination_uri`` is a ``gs://`` object, and the copy runs in
      Cloud Storage with the credentials of ``destination_connection_id``, as
      Airflow's ``GCSToGCSOperator`` does. With a storage root set, both
      URIs are files under it.
    * ``sftp``: ``destination_uri`` is the remote folder, and the file keeps
      its name. ``destination_connection_id`` is the SFTP connection
      (``debussy.provider.connections``).
    * ``local``: ``destination_uri`` is a file path.

    ``s3``, ``azure_blob`` and ``adls`` run on Airflow only for now.
    ``gcp_conn_id`` reads the source for ``sftp`` and ``local``.
    """
    destination_type = destination_type.lower()
    if destination_type in ("s3", "azure_blob", "adls"):
        raise ValueError(
            f"destination_type {destination_type!r} runs on Airflow only for now"
        )
    if destination_type == "gcs":
        if not destination_uri.startswith("gs://"):
            raise ValueError(
                f"A gcs destination is a gs:// URI, got {destination_uri!r}"
            )
        source, destination = local_uri(source_uri), local_uri(destination_uri)
        if source.startswith("gs://") and destination.startswith("gs://"):
            from debussy.provider.gcp import storage

            return storage.copy(
                source, destination, gcp_conn_id=destination_connection_id
            )
        return write_file(destination, read_file(source))
    data = read_file(source_uri, conn_id=gcp_conn_id)
    if destination_type == "local":
        return write_file(destination_uri, data)
    if destination_type == "sftp":
        from debussy.provider import sftp
        from debussy.provider.connections import resolve_connection

        settings = resolve_connection(
            destination_connection_id, gcp_conn_id=gcp_conn_id
        )
        file_name = os.path.basename(source_uri.rstrip("/"))
        return sftp.upload(settings, destination_uri, file_name, data)
    raise ValueError(
        f"Unsupported destination_type {destination_type!r}: use gcs, sftp or local"
    )
