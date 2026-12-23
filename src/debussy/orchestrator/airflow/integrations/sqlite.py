"""SQLite on Airflow: the type of its connections, and the provider with their hook."""

#: The package with the provider's hook.
PROVIDER_PACKAGE = "apache-airflow-providers-sqlite"

#: Database -> the type of its Airflow connections
#: (``debussy.orchestrator.airflow.connections``).
DATABASE_CONNECTION_TYPES = {"sqlite": "sqlite"}
