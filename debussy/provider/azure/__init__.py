"""Microsoft Azure. Only the Airflow side exists so far
(``debussy.provider.azure.airflow``): local runs do not write to Azure
storage yet."""

#: The provider's Airflow side (``debussy.orchestrator.airflow``).
AIRFLOW = "debussy.provider.azure.airflow"
