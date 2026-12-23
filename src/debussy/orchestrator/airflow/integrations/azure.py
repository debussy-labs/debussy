"""Azure Blob Storage and Data Lake Storage Gen2 on Airflow.

The hooks of Debussy's own operators for ``wasbs://`` and ``abfss://`` URIs, with the
Microsoft Azure provider (``debussy[airflow-azure]``), and the Data Lake client of an
Airflow connection for the provider's functions (``debussy.provider.cloud.azure``).
"""

from urllib.parse import urlsplit

#: The package with the Microsoft Azure provider's hooks.
PROVIDER_PACKAGE = "apache-airflow-providers-microsoft-azure"

#: Airflow provider package -> the Debussy extra that installs it.
AIRFLOW_EXTRAS = {PROVIDER_PACKAGE: "airflow-azure"}


def adls_hook(conn_id):
    """The Data Lake hook of the Airflow connection ``conn_id``."""
    from airflow.providers.microsoft.azure.hooks.data_lake import (
        AzureDataLakeStorageV2Hook,
    )

    return AzureDataLakeStorageV2Hook(adls_conn_id=conn_id)


def service_client(conn_id: str):
    """The ``DataLakeServiceClient`` of the Airflow connection ``conn_id``.

    It comes from ``AzureDataLakeStorageV2Hook``: the storage account is the
    connection's.
    """
    return adls_hook(conn_id).get_conn()


def container_and_path(uri: str) -> tuple[str, str]:
    """The container (or file system) and path of an Azure URI.

    The URI is ``<scheme>://<container>@<account>.<host>/<path>``: ``wasbs://`` for Blob
    Storage, ``abfss://`` for Data Lake Storage Gen2. The account comes from the Airflow
    connection.
    """
    parts = urlsplit(uri)
    if parts.scheme not in ("wasb", "wasbs", "abfs", "abfss"):
        raise ValueError(f"Expected a wasbs:// or abfss:// URI, got {uri!r}")
    container = parts.netloc.partition("@")[0]
    path = parts.path.lstrip("/")
    if not container or not path:
        raise ValueError(f"{uri!r} must name a container and a path")
    return container, path


def azure_blob_download(uri: str, local_path: str, conn_id: str | None) -> None:
    """Download a Blob Storage blob to ``local_path``."""
    from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

    container, blob = container_and_path(uri)
    WasbHook(wasb_conn_id=conn_id).get_file(local_path, container, blob)


def azure_blob_upload(local_path: str, uri: str, conn_id: str | None) -> None:
    """Upload ``local_path`` to a Blob Storage blob, replacing it."""
    from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

    container, blob = container_and_path(uri)
    WasbHook(wasb_conn_id=conn_id).load_file(
        local_path, container, blob, overwrite=True
    )


def adls_download(uri: str, local_path: str, conn_id: str | None) -> None:
    """Download a Data Lake Storage Gen2 file to ``local_path``."""
    file_system, path = container_and_path(uri)
    client = adls_hook(conn_id).get_file_system(file_system).get_file_client(path)
    data = client.download_file()
    with open(local_path, "wb") as file:
        data.readinto(file)


def adls_upload(local_path: str, uri: str, conn_id: str | None) -> None:
    """Upload ``local_path`` to a Data Lake Storage Gen2 file, replacing it."""
    file_system, path = container_and_path(uri)
    adls_hook(conn_id).upload_file(file_system, path, local_path, overwrite=True)


def _storage():
    from debussy.provider.cloud.azure import storage

    return storage


def adls_read(uri: str, conn_id: str | None) -> bytes:
    """The bytes of a Data Lake Storage Gen2 file."""
    return _storage().download(uri, conn_id)


def adls_list(pattern: str, conn_id: str | None) -> list[str]:
    """The files matching ``<folder>/<glob>``, sorted."""
    return _storage().list_objects(pattern, conn_id)


def adls_replace_directory(
    uri: str, file_name: str, data: bytes, conn_id: str | None
) -> str:
    """Replace the folder ``uri`` with one file. Returns its URI."""
    return _storage().replace_prefix(uri, file_name, data, conn_id)


def adls_delete_directory(uri: str, conn_id: str | None) -> None:
    """Delete the folder ``uri``."""
    _storage().delete_prefix(uri, conn_id)


#: Storage type -> its operations with the provider's hook (see
#: ``debussy.orchestrator.airflow.storages``).
STORAGES = {
    "azure_blob": {
        "schemes": ("wasb", "wasbs"),
        "download": azure_blob_download,
        "upload": azure_blob_upload,
        "provider": PROVIDER_PACKAGE,
    },
    "adls": {
        "schemes": ("abfs", "abfss"),
        "download": adls_download,
        "upload": adls_upload,
        "read": adls_read,
        "list": adls_list,
        "replace_directory": adls_replace_directory,
        "delete_directory": adls_delete_directory,
        "provider": PROVIDER_PACKAGE,
    },
}

#: Connection kind -> the function that reads it
#: (``debussy.orchestrator.airflow.connections``).
CONNECTIONS = {"azure": service_client}
