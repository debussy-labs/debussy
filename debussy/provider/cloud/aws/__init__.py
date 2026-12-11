"""Amazon Web Services. Only the Airflow side exists so far
(``debussy.provider.cloud.aws.airflow``): local runs do not write to S3 yet."""

#: The provider's Airflow side (``debussy.orchestrator.airflow``).
AIRFLOW = "debussy.provider.cloud.aws.airflow"

#: ``storage.to_storage`` destinations; ``None``: no local copy yet, only
#: Airflow's (``debussy.provider.routing.storage.copy_file``).
STORAGE_DESTINATIONS = {"s3": None}
