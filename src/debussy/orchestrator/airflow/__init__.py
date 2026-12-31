"""Airflow orchestrator.

``load_dags`` is imported on first use because it pulls in every pipeline, which in turn
import this package.

What only Airflow has for a provider is in a module of its own, in ``integrations/``,
named in the entry points ``debussy.airflow_integrations``. It declares:

* ``PROVIDER_PACKAGE``: the Airflow provider package its operators and hooks come from.
* ``AIRFLOW_EXTRAS``: Airflow provider package -> the Debussy extra that installs it.
* ``OPERATOR_ACTIONS``: action name -> ``"module:OperatorClass"``, and ``FACTORIES``:
  action name -> a function that builds the operator
  (``debussy.orchestrator.airflow.tasks.actions``).
* ``AIRFLOW_WAREHOUSES``: warehouse -> the factory of its ``warehouse.*`` operators.
* ``AIRFLOW_SPARK_RUNNERS``: Spark runner -> action -> the factory of its operator.
* ``STORAGES``: storage type -> its operations
  (``debussy.orchestrator.airflow.storages``).
* ``RDBMS_CONNECTION_TYPES``: database -> the type of its Airflow connections, and
  ``HOOK_PACKAGES``: that type -> the Airflow provider package with its hook
  (``debussy.orchestrator.airflow.connections``).
* ``HOOK_ROWS``: connection type -> a function that prepares a row for the hook's
  ``insert_rows``. Other hooks receive a tuple of the original values.
* ``CONNECTIONS``: platform type -> the function that reads such a connection by its id
  (``debussy.connections.orchestrated``).
"""


def __getattr__(name):
    if name in ("load_dags", "build_dag"):
        from debussy.orchestrator.airflow.dag import loader

        return getattr(loader, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
