"""The Spark runners: which provider runs the ``spark.*`` actions
(``debussy.core.contracts.actions.spark``) where.

Each provider package declares its runners in ``SPARK_RUNNERS``: runner name
-> ``{"module": ..., "runtime": bool, ...}``. The module has a function per
action (``start``, ``submit``, ``stop``; a runner without a runtime needs only
``submit``), taking the params of ``debussy.core.contracts.actions.spark``. The declaration
says:

* ``runtime``: the runner starts a runtime for the job (a cluster), so
  motifs emit ``spark.start`` and ``spark.stop`` around ``spark.submit``;
* ``provider``: the runner needs the engine's provider, with a project and a
  region;
* ``packaged_files``: the runner reads the job files of the installed
  package (a local run) instead of the copies ``debussy env create`` uploads.

``SPARK_DEFAULT_RUNNERS`` maps a provider type to the runner an environment
gets when ``engines.spark.runner`` is left out. On Airflow, a provider's
Airflow module may declare ``AIRFLOW_SPARK_RUNNERS``: runner -> action ->
a factory building the provider's operators. Without one, the action runs in
the task with ``DebussyActionOperator``.

To add a runner, for example EMR Serverless:

1. Write ``debussy/provider/cloud/aws/emr_serverless_runner.py`` with ``submit``.
2. Declare ``SPARK_RUNNERS = {"emr_serverless": {"module": ..., "runtime":
   False, "provider": True}}`` in ``debussy/provider/cloud/aws/__init__.py``.
3. Optionally declare ``AIRFLOW_SPARK_RUNNERS`` in
   ``debussy/provider/cloud/aws/airflow.py``, building ``EmrServerlessStartJobOperator``.

A cloud-agnostic platform (Databricks...) gets a provider package of its own.
"""

from importlib import import_module
from types import ModuleType

from debussy.provider import declared


def registered() -> dict[str, dict]:
    """Runner name -> its declaration."""
    return declared("SPARK_RUNNERS")


def declaration(runner: str) -> dict:
    """The declaration of ``runner``."""
    runners = registered()
    if runner not in runners:
        raise ValueError(
            f"Unknown Spark runner {runner!r}: the runners are {sorted(runners)}"
        )
    return runners[runner]


def implementation(runner: str) -> ModuleType:
    """The module that implements ``runner``."""
    return import_module(declaration(runner)["module"])


def has_runtime(runner: str) -> bool:
    """Whether ``runner`` starts a runtime for the job."""
    return bool(declaration(runner).get("runtime"))


def uses_packaged_files(runner: str) -> bool:
    """Whether ``runner`` reads the installed package's job files."""
    return bool(declaration(runner).get("packaged_files"))


def run(action: str, runner: str, **params):
    """Run the ``spark.<action>`` action on ``runner``."""
    return getattr(implementation(runner), action.rpartition(".")[2])(**params)
