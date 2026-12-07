"""Amazon Web Services. Only the Airflow side exists so far
(``debussy.provider.aws.airflow``): local runs do not write to S3 yet."""

#: The provider's Airflow side (``debussy.orchestrator.airflow``).
AIRFLOW = "debussy.provider.aws.airflow"
