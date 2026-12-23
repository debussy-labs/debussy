"""SQL Server on Airflow: the type of its connections, and the provider with their hook."""

#: The package with the provider's hook.
PROVIDER_PACKAGE = "apache-airflow-providers-microsoft-mssql"

#: Database -> the type of its Airflow connections
#: (``debussy.orchestrator.airflow.connections``).
DATABASE_CONNECTION_TYPES = {"mssql": "mssql"}

#: Airflow provider package -> the Debussy extra that installs it.
AIRFLOW_EXTRAS = {PROVIDER_PACKAGE: "airflow-mssql"}
