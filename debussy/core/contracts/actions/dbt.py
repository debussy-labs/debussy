"""The dbt action: run a dbt project.

``dbt.run``
    Run ``dbt run`` for the project in ``dir`` (``profiles_dir``, ``target``),
    with the warehouse connection ``connection_id``. ``models``, ``select``,
    ``exclude``, ``vars``, ``full_refresh``, ``warn_error``, ``verbose``,
    ``data``, ``schema`` and ``dbt_bin`` are passed to dbt; ``project_name``
    names the run in the logs.

Only the Airflow orchestrator implements it so far.
"""

RUN = "dbt.run"

#: Every dbt action.
ACTIONS = (RUN,)
