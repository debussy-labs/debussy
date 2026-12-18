"""dbt: the ``dbt run`` command, its profiles file and the local ``dbt.run`` action.

dbt runs as a subprocess, never imported: its dependencies do not meet
Debussy's, and ``dbt_bin`` can name a dbt installed in another virtual
environment. Both orchestrators build the command with ``command``. The Airflow
orchestrator runs it with ``DebussyDbtRunOperator``
(``debussy.orchestrator.airflow.operators.dbt``), the local one with
``run.run``.

Locally, a profile target can leave out what Debussy knows: each provider
fills the targets of its dbt adapter (``DBT_PROFILES`` in
``debussy.provider``, see ``profiles``).
"""
