"""Microsoft Azure, with the ADLS Gen2 and identity libraries.

Install them with ``pip install "debussy[azure]"``.

* ``uris``: bucket values (``<container>/<path>``) as
  ``abfss://<container>@<account>.dfs.core.windows.net/<path>``, with the
  platform's storage ``account``.
* ``credentials``: which credentials a connection id uses
  (``DEBUSSY__AZURE__<ID>``, else ``DefaultAzureCredential``; on Airflow, the
  ``adls`` connection).
* ``storage``: ADLS Gen2 files and containers, for every part of Debussy that
  reads or writes storage, and ``debussy env check/create``.
* ``spark``: ABFS for the local Spark runner.
* ``scaffold``: ``debussy init`` with platform ``azure``.
* ``airflow``: the Blob Storage and ADLS hooks of Debussy's own Airflow
  operators.

Azure can be the platform (``platform: {type: azure, account: ...}``) or one
of the other ``providers`` (Blob Storage and ADLS reverse ETL destinations).
Spark jobs run with the ``local`` runner for now. Lifecycle rules (the
expiry of staged credentials) are a storage account setting that the data
plane cannot change: ``debussy env check`` reports it, and the account's
lifecycle management sets it.
"""

#: Platform type -> the scheme of its storage URIs (``ConfigEnvironment``).
STORAGE_SCHEMES = {"azure": "abfss"}

#: Platform type -> the function that builds a bucket value's URI: it needs
#: the storage account.
BUCKET_URIS = {"azure": "debussy.provider.cloud.azure.uris:bucket_uri"}

#: Storage URI scheme -> the module with ``bucket_exists`` and
#: ``create_bucket`` (``debussy.routing.resources``).
BUCKETS = {"abfss": "debussy.provider.cloud.azure.storage"}

#: Storage URI scheme -> the module that reads and writes its files
#: (``debussy.routing.storage``).
FILE_SYSTEMS = {
    "abfss": "debussy.provider.cloud.azure.storage",
    "abfs": "debussy.provider.cloud.azure.storage",
}

#: ``storage.to_storage`` destinations; ``None``: no local copy yet, only
#: Airflow's (``debussy.routing.storage.copy_file``).
STORAGE_DESTINATIONS = {
    "azure_blob": None,
    "adls": "debussy.provider.cloud.azure.storage:copy_to",
}

#: Platform type -> its part of a new environment file (``debussy init``).
SCAFFOLD = {"azure": "debussy.provider.cloud.azure.scaffold"}

#: Platform type -> the Spark runner used when the environment names none:
#: the local runner until an Azure runner comes.
SPARK_DEFAULT_RUNNERS = {"azure": "local"}

#: URI scheme -> the module whose ``local_config(connection_id, hosts)``
#: gives a local Spark job what it needs to read and write that scheme.
SPARK_STORAGE = {"abfss": "debussy.provider.cloud.azure.spark"}

#: Top-level module -> the extra that installs it (``debussy.registry.providers.missing_extra``).
EXTRAS = {"azure": "azure"}
