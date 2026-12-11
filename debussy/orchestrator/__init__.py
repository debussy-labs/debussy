"""Orchestrators: where the pipelines run. Each turns a pipeline into its own
workflow (``debussy.core.contracts.workflow.build_workflow``) and implements the named
actions the motifs use.

* ``airflow``: DAGs, with operators and the ``load_dags`` loader (extra
  ``airflow``).
* ``local``: in-process runs, used by the ``debussy`` command (base install).
"""

#: The orchestrators, by the name a pipeline's own settings for one go under
#: (``pipeline.airflow:``). A new orchestrator adds its name here.
ORCHESTRATORS = ("airflow", "local")
