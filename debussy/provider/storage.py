"""Read and write files, wherever the storage is.

A storage URI is a local path (or ``file://<path>``), or a cloud URI:
``gs://<bucket>/<path>`` (``debussy.provider.gcp.storage``, extra ``gcp``).
A provider adds its scheme to ``replace_directory``. With a storage root
set (``debussy.provider.nocloud``), ``gs://`` URIs are written under that
directory instead.
"""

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
