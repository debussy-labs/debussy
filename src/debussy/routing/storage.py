"""Read and write files, wherever the storage is.

A storage URI is a local path (or ``file://<path>``), or a URI whose scheme a
provider declares in ``FILE_SYSTEMS`` (``gs://<bucket>/<path>``:
``debussy.provider.cloud.gcp``, extra ``gcp``). That module defines
``replace_prefix(uri, file_name, data, conn_id)``, ``delete_prefix(uri,
conn_id)``, ``download(uri, conn_id)``, ``list_objects(pattern, conn_id)``,
``download_to_file(uri, local_path, conn_id)`` and ``upload(uri, data,
conn_id)``, called with positional arguments; ``conn_id`` selects the
provider's credentials. With a storage root set (the local provider,
``debussy.registry.providers.local()``), cloud URIs are written under that directory
instead.

``copy_file`` is the local implementation of the ``storage.to_storage``
action: it copies a file to a local path, or to a destination type a provider
declares in ``STORAGE_DESTINATIONS`` (``gcs``, ``sftp``).
"""

import re
import shutil
from importlib import import_module
from pathlib import Path
from types import ModuleType

from debussy.registry.providers import declared, local


def _local_uri(uri: str) -> str:
    return local().local_uri(uri)


def _file_system(uri: str) -> ModuleType | None:
    """The module of ``uri``'s scheme, or ``None`` for a local path.

    An unknown scheme is an error.
    """
    if "://" not in uri or uri.startswith("file://"):
        return None
    scheme = uri.split("://", 1)[0]
    systems = declared("FILE_SYSTEMS")
    module = systems.get(scheme)
    if module is None:
        known = ", ".join(f"{name}://" for name in sorted(systems))
        raise ValueError(
            f"Unsupported storage {uri!r}: use a local path or one of {known}"
        )
    return import_module(module)


def _local_path(uri: str) -> Path:
    if uri.startswith("file://"):
        uri = uri[len("file://") :]
    return Path(uri)


def replace_directory(
    uri: str, file_name: str, data: bytes, conn_id: str | None = None
) -> str:
    """Replace the files under the directory ``uri`` with one file.

    The file is ``file_name``, holding ``data``. Returns the file's URI or path.
    ``conn_id`` selects the provider's credentials, for cloud storage.
    """
    uri = _local_uri(uri.strip().rstrip("/"))
    if system := _file_system(uri):
        return system.replace_prefix(uri, file_name, data, conn_id)
    directory = _local_path(uri)
    if directory.exists():
        shutil.rmtree(directory)
    directory.mkdir(parents=True)
    path = directory / file_name
    path.write_bytes(data)
    return str(path)


def delete_directory(uri: str, conn_id: str | None = None) -> None:
    """Delete the files under the directory ``uri``.

    A missing directory is not an error.
    """
    uri = _local_uri(uri.strip().rstrip("/"))
    if system := _file_system(uri):
        system.delete_prefix(uri, conn_id)
        return
    directory = _local_path(uri)
    if directory.exists():
        shutil.rmtree(directory)


def read_file(uri: str, conn_id: str | None = None) -> bytes:
    """The bytes of the file at ``uri``.

    ``conn_id`` selects the provider's credentials, for cloud storage.
    """
    uri = _local_uri(uri.strip())
    if system := _file_system(uri):
        return system.download(uri, conn_id)
    return _local_path(uri).read_bytes()


def list_files(pattern: str, conn_id: str | None = None) -> list[str]:
    """The files matching ``pattern``, sorted.

    A pattern is a path or URI whose file name may hold ``*`` (``part-*.parquet``). A
    pattern without ``*`` lists the file itself, if it exists. ``conn_id`` selects the
    provider's credentials, for cloud storage.
    """
    pattern = _local_uri(pattern.strip())
    if system := _file_system(pattern):
        return system.list_objects(pattern, conn_id)
    path = _local_path(pattern)
    return sorted(str(match) for match in path.parent.glob(path.name))


def download_file(uri: str, local_path: str, conn_id: str | None = None) -> None:
    """Copy the file at ``uri`` to ``local_path``, without holding it in memory.

    ``conn_id`` selects the provider's credentials, for cloud storage.
    """
    uri = _local_uri(uri.strip())
    if system := _file_system(uri):
        system.download_to_file(uri, local_path, conn_id)
        return
    shutil.copyfile(_local_path(uri), local_path)


def write_file(uri: str, data: bytes, conn_id: str | None = None) -> str:
    """Write ``data`` to the file at ``uri``, creating its folders.

    Returns the file's URI or path.
    """
    uri = _local_uri(uri.strip())
    if system := _file_system(uri):
        return system.upload(uri, data, conn_id)
    path = _local_path(uri)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return str(path)


def copy_file(
    source_uri: str,
    destination_uri: str,
    destination_type: str = "gcs",
    destination_connection_id: str | None = None,
    storage_conn_id: str | None = None,
) -> str:
    """Copy the file at ``source_uri`` to ``destination_uri``.

    Returns where it went.

    * ``local``: ``destination_uri`` is a file path.
    * a type a provider declares in ``STORAGE_DESTINATIONS``: its function
      ``(source_uri, destination_uri, destination_connection_id,
      storage_conn_id)`` copies the file (``gcs``: in Cloud Storage; ``sftp``: to
      the remote folder ``destination_uri``).

    A type declared with ``None`` (``azure_blob``) runs on Airflow only for
    now (``local_destination_types``). ``storage_conn_id`` reads the source.
    """
    destination_type = destination_type.lower()
    if destination_type == "local":
        return write_file(
            destination_uri, read_file(source_uri, conn_id=storage_conn_id)
        )
    check_destination_type(destination_type)
    copier = declared("STORAGE_DESTINATIONS")[destination_type]
    if copier is None:
        raise ValueError(
            f"destination_type {destination_type!r} runs on Airflow only for now"
        )
    module, _, function = copier.partition(":")
    return getattr(import_module(module), function)(
        source_uri, destination_uri, destination_connection_id, storage_conn_id
    )


def destination_types() -> tuple[str, ...]:
    """The ``storage.to_storage`` destination types, sorted.

    They are ``local`` and the ones the providers declare.
    """
    return tuple(sorted({"local", *declared("STORAGE_DESTINATIONS")}))


def check_destination_type(destination_type: str) -> None:
    """Raise a ``ValueError`` when no provider declares ``destination_type``."""
    known = destination_types()
    if destination_type not in known:
        raise ValueError(
            f"Unsupported destination_type {destination_type!r}: use {', '.join(known)}"
        )


def local_destination_types() -> frozenset[str]:
    """The ``storage.to_storage`` destination types that run locally.

    They are ``local`` and the ones a provider declares with a function.
    """
    destinations = declared("STORAGE_DESTINATIONS")
    return frozenset(
        {"local", *(name for name, copier in destinations.items() if copier)}
    )


def glob_regex(glob: str) -> re.Pattern:
    """A file name glob as a regex.

    ``*`` does not cross ``/``, as in Cloud Storage's ``match_glob``. For the providers'
    ``list_objects``.
    """
    return re.compile("[^/]*".join(re.escape(part) for part in glob.split("*")))
