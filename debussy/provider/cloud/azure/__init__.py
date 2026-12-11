"""Microsoft Azure. Only the Airflow side exists so far
(``debussy.provider.cloud.azure.airflow``): local runs do not write to Azure
storage yet."""

#: The provider's Airflow side (``debussy.orchestrator.airflow``).
AIRFLOW = "debussy.provider.cloud.azure.airflow"

#: ``storage.to_storage`` destinations; ``None``: no local copy yet, only
#: Airflow's (``debussy.provider.routing.storage.copy_file``).
STORAGE_DESTINATIONS = {"azure_blob": None, "adls": None}
