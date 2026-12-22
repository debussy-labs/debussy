"""Orchestrators: where the pipelines run.

Each turns a pipeline into its own workflow
(``debussy.core.contracts.workflow.build_workflow``) and implements the named actions
the motifs use.

* ``airflow``: DAGs, with operators and the ``load_dags`` loader (extra
  ``airflow``).
* ``local``: in-process runs, used by the ``debussy`` command (base install).
"""
