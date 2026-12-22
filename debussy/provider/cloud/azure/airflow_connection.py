"""The Data Lake client of an Azure connection of Airflow.

Apart from ``airflow``, which reads storage through ``credentials``, so ``credentials``
can use it without a cycle.
"""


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
