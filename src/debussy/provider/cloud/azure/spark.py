"""Azure Data Lake Storage Gen2 for Spark jobs that run outside Azure.

It is for the ``local`` runner (``debussy.provider.cloud.nocloud.spark``).

The PySpark of ``pip`` cannot read ``abfss://`` without Hadoop's ABFS
connector. When a local job names ``abfss://`` URIs and no storage root
stands in for the containers, the local runner adds
``local_config(connection_id)``: the package ``org.apache.hadoop:hadoop-azure``
of the Hadoop version PySpark ships, and the ABFS properties of the
connection's credentials (``DEBUSSY__AZURE__<ID>``: ``account_key``,
``sas_token``, or a service principal). Those are secret, so the runner
passes them to the job in its environment, which only its user can read,
never on the command line or on disk. ``DefaultAzureCredential`` (``az login``, a managed identity)
has no Hadoop equivalent: give the job one of the three.

The properties name the storage account, so they cover the accounts of the
job's URIs (``hosts``). ``spark_config.properties`` win over them.
"""

from debussy.engine.spark import hadoop_version
from debussy.provider.cloud.azure.credentials import azure_settings


def secret_properties(account: str, connection_id: str | None) -> dict[str, str]:
    """The ABFS properties of the credentials of ``connection_id``.

    They are for the storage account ``account``.
    """
    settings = azure_settings(connection_id)
    host = f"{account}.dfs.core.windows.net"
    if settings.account_key:
        return {f"spark.hadoop.fs.azure.account.key.{host}": settings.account_key}
    if settings.sas_token:
        return {
            f"spark.hadoop.fs.azure.account.auth.type.{host}": "SAS",
            f"spark.hadoop.fs.azure.sas.fixed.token.{host}": settings.sas_token,
        }
    if settings.client_id:
        endpoint = (
            f"https://login.microsoftonline.com/{settings.tenant_id}/oauth2/token"
        )
        return {
            f"spark.hadoop.fs.azure.account.auth.type.{host}": "OAuth",
            f"spark.hadoop.fs.azure.account.oauth.provider.type.{host}": (
                "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
            ),
            f"spark.hadoop.fs.azure.account.oauth2.client.id.{host}": settings.client_id,
            f"spark.hadoop.fs.azure.account.oauth2.client.secret.{host}": (
                settings.client_secret
            ),
            f"spark.hadoop.fs.azure.account.oauth2.client.endpoint.{host}": endpoint,
        }
    raise ValueError(
        "A local Spark job reads abfss:// with the account_key, sas_token or "
        "service principal (tenant_id, client_id, client_secret) of "
        "DEBUSSY__AZURE__<CONNECTION_ID>"
    )


def local_config(connection_id: str | None, hosts: tuple[str, ...] = ()) -> dict:
    """What a local Spark job needs for ``abfss://``.

    It is ``packages`` and ``secret_properties`` for the storage account of each host in
    ``hosts`` (``<account>.dfs.core.windows.net``).
    """
    secrets: dict[str, str] = {}
    for host in hosts:
        secrets.update(secret_properties(host.split(".", 1)[0], connection_id))
    return {
        "packages": [f"org.apache.hadoop:hadoop-azure:{hadoop_version()}"],
        "secret_properties": secrets,
    }
