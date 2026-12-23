"""MySQL and MariaDB on Airflow: the type of its connections, and the provider with their hook."""

#: The package with the provider's hook.
PROVIDER_PACKAGE = "apache-airflow-providers-mysql"

#: Database -> the type of its Airflow connections
#: (``debussy.orchestrator.airflow.connections``).
DATABASE_CONNECTION_TYPES = {"mysql": "mysql"}

#: Airflow provider package -> the Debussy extra that installs it.
AIRFLOW_EXTRAS = {PROVIDER_PACKAGE: "airflow-mysql"}
