"""The orchestrators, and what each has for the providers."""

#: The orchestrators, by the name a pipeline's own settings for one go under
#: (``pipeline.airflow:``). A new orchestrator adds its name here.
ORCHESTRATORS = ("airflow", "local")

#: The Airflow side of each provider that has one: the provider operators, hooks and
#: connections of ``debussy.orchestrator.airflow``, which loads them. A module may
#: declare ``OPERATOR_ACTIONS``, ``FACTORIES``, ``AIRFLOW_WAREHOUSES``,
#: ``AIRFLOW_SPARK_RUNNERS``, ``STORAGES`` and ``CONNECTIONS``.
AIRFLOW_INTEGRATIONS = (
    "debussy.orchestrator.airflow.integrations.gcp",
    "debussy.orchestrator.airflow.integrations.aws",
    "debussy.orchestrator.airflow.integrations.azure",
    "debussy.orchestrator.airflow.integrations.sftp",
)

#: The orchestrators that keep connections of their own: a variable set in the
#: environment of each of their tasks -> the module that reads the connections there
#: (``debussy.connections.orchestrated``).
TASK_CONNECTIONS = {
    "AIRFLOW_CTX_DAG_ID": "debussy.orchestrator.airflow.connections",
}
