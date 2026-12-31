"""The relational databases on Airflow: their connections, and the providers with the hooks.

One module for all of them: names, and small functions such as a value conversion. A
database that needs operators of its own gets a module, and so does one that is not
relational, such as a document store.
"""

from decimal import Decimal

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


def _mssql_row(values) -> tuple:
    # Airflow calls str() on decimals. SQL Server cannot convert text such as
    # "0E-9" to a decimal, so keep the scale and write out the digits.
    return tuple(
        format(value, "f") if isinstance(value, Decimal) else value for value in values
    )


#: Airflow connection type -> prepare the values for the hook's insert_rows.
HOOK_ROWS = {"mssql": _mssql_row}
