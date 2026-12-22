"""Which credentials an Azure connection id uses.

Inside an Airflow task, ``conn_id`` names an Airflow connection (type
``adls``), read by ``debussy.provider.cloud.azure.airflow_connection``.
Elsewhere it selects:

* ``DEBUSSY__AZURE__<CONN_ID>`` (the connection id in upper case), a JSON
  object with one of: ``account_key``; ``sas_token``; or ``tenant_id``,
  ``client_id`` and ``client_secret`` (a service principal). For example
  ``DEBUSSY__AZURE__AZURE_DEBUSSY='{"tenant_id": "...", "client_id": "...", "client_secret": "..."}'``.
* Otherwise ``DefaultAzureCredential``: ``AZURE_*`` variables, a managed
  identity, or ``az login``.
"""

import json
import os
from dataclasses import dataclass

DEFAULT_CONN_ID = "azure_data_lake_default"
KEYS = ("account_key", "sas_token", "tenant_id", "client_id", "client_secret")


@dataclass(frozen=True)
class AzureSettings:
    """The settings of one connection id, from ``DEBUSSY__AZURE__<CONN_ID>``."""

    account_key: str | None = None
    sas_token: str | None = None
    tenant_id: str | None = None
    client_id: str | None = None
    client_secret: str | None = None


def azure_settings(conn_id: str | None) -> AzureSettings:
    """The settings of ``conn_id`` from ``DEBUSSY__AZURE__<CONN_ID>``."""
    conn_id = conn_id or DEFAULT_CONN_ID
    name = "DEBUSSY__AZURE__" + conn_id.upper().replace("-", "_").replace(".", "_")
    raw = os.environ.get(name)
    if not raw:
        return AzureSettings()
    try:
        data = json.loads(raw)
    except ValueError:
        raise ValueError(f"{name} must be a JSON object") from None
    if not isinstance(data, dict) or set(data) - set(KEYS):
        raise ValueError(f"{name} accepts {', '.join(KEYS)}; got {sorted(data)}")
    return AzureSettings(**data)


def credential(settings: AzureSettings):
    """The credential of ``settings`` for the Azure SDK clients."""
    if settings.account_key:
        return settings.account_key
    if settings.sas_token:
        return settings.sas_token
    if settings.client_id:
        from azure.identity import ClientSecretCredential

        return ClientSecretCredential(
            settings.tenant_id, settings.client_id, settings.client_secret
        )
    from azure.identity import DefaultAzureCredential

    return DefaultAzureCredential()


def service_client(account: str, conn_id: str | None):
    """A ``DataLakeServiceClient`` of the storage account ``account``.

    It uses the credentials of ``conn_id``: its Airflow connection inside an Airflow
    task (whose account wins), else ``azure_settings``.
    """
    if os.environ.get("AIRFLOW_CTX_DAG_ID"):
        from debussy.provider.cloud.azure import airflow_connection

        return airflow_connection.service_client(conn_id or DEFAULT_CONN_ID)
    from azure.storage.filedatalake import DataLakeServiceClient

    return DataLakeServiceClient(
        account_url=f"https://{account}.dfs.core.windows.net",
        credential=credential(azure_settings(conn_id)),
    )
