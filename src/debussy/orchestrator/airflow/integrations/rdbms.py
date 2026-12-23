"""The relational databases on Airflow: their connections, and the providers with the hooks.

One module for all of them, since Airflow has only names for each: their hooks run SQL
the same way. A database that needs operators or functions of its own gets a module, and
so does one that is not relational, such as a document store.
"""

#: Database -> the type of its Airflow connections
#: (``debussy.orchestrator.airflow.connections``).
RDBMS_CONNECTION_TYPES = {
    "mysql": "mysql",
    "postgresql": "postgres",
    "mssql": "mssql",
    "sqlite": "sqlite",
}

#: Airflow connection type -> the Airflow provider package with its hook.
HOOK_PACKAGES = {
    "mysql": "apache-airflow-providers-mysql",
    "postgres": "apache-airflow-providers-postgres",
    "mssql": "apache-airflow-providers-microsoft-mssql",
    "sqlite": "apache-airflow-providers-sqlite",
}

#: Airflow provider package -> the Debussy extra that installs it.
AIRFLOW_EXTRAS = {
    "apache-airflow-providers-mysql": "airflow-mysql",
    "apache-airflow-providers-postgres": "airflow-postgresql",
    "apache-airflow-providers-microsoft-mssql": "airflow-mssql",
}
