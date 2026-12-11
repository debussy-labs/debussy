"""Azure Blob Storage and Data Lake Storage Gen2 on Airflow: the hooks of
Debussy's own operators for ``wasbs://`` and ``abfss://`` URIs, with the
Microsoft Azure provider (``debussy[airflow-azure]``). The only module of
``debussy.provider.cloud.azure`` that imports Airflow; see
``debussy.provider.cloud.gcp.airflow`` for why the Airflow side of a cloud is a
module of its own."""

from urllib.parse import urlsplit

#: The package with the Microsoft Azure provider's hooks.
PROVIDER_PACKAGE = "apache-airflow-providers-microsoft-azure"


def container_and_path(uri: str) -> tuple[str, str]:
    """The container (or file system) and path of an Azure URI,
    ``<scheme>://<container>@<account>.<host>/<path>``: ``wasbs://`` for Blob
    Storage, ``abfss://`` for Data Lake Storage Gen2. The account comes from
    the Airflow connection."""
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


def _adls_hook(conn_id):
    from airflow.providers.microsoft.azure.hooks.data_lake import (
        AzureDataLakeStorageV2Hook,
    )

    return AzureDataLakeStorageV2Hook(adls_conn_id=conn_id)


def adls_download(uri: str, local_path: str, conn_id: str | None) -> None:
    """Download a Data Lake Storage Gen2 file to ``local_path``."""
    file_system, path = container_and_path(uri)
    client = _adls_hook(conn_id).get_file_system(file_system).get_file_client(path)
    data = client.download_file()
    with open(local_path, "wb") as file:
        data.readinto(file)


def adls_upload(local_path: str, uri: str, conn_id: str | None) -> None:
    """Upload ``local_path`` to a Data Lake Storage Gen2 file, replacing it."""
    file_system, path = container_and_path(uri)
    _adls_hook(conn_id).upload_file(file_system, path, local_path, overwrite=True)


#: Storage type -> its operations with the provider's hook (see
#: ``debussy.orchestrator.airflow.operators.storages``).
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
        "provider": PROVIDER_PACKAGE,
    },
}
