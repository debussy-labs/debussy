"""The Spark runners: which provider runs the ``spark.*`` actions where.

The actions are in ``debussy.core.contracts.actions.spark``.

Each provider package declares its runners in ``SPARK_RUNNERS``: runner name
-> ``{"module": ..., "runtime": bool, ...}``. The module has a function per
action (``start``, ``submit``, ``stop``; a runner without a runtime needs only
``submit``), taking the params of ``debussy.core.contracts.actions.spark``. The declaration
says:

* ``runtime``: the runner starts a runtime for the job (a cluster), so
  motifs emit ``spark.start`` and ``spark.stop`` around ``spark.submit``;
* ``platform``: the platform type the runner runs on (``gcp`` for Dataproc),
  whose project and region it needs;
* ``packaged_files``: the runner reads the job files of the installed
  package (a local run) instead of the copies ``debussy env create`` uploads.

``SPARK_DEFAULT_RUNNERS`` maps a platform type to the runner an environment
gets when ``engines.spark.runner`` is left out. On Airflow, a
provider's integration may declare ``AIRFLOW_SPARK_RUNNERS``: runner -> action ->
a factory building the provider's operators. Without one, the action runs in
the task with ``DebussyActionOperator``.

To add a runner, for example EMR Serverless:

1. Write ``src/debussy/provider/cloud/aws/emr_serverless_runner.py`` with ``submit``.
2. Declare ``SPARK_RUNNERS = {"emr_serverless": {"module": ..., "runtime":
   False, "platform": "aws"}}`` in ``src/debussy/provider/cloud/aws/__init__.py``.
3. Optionally declare ``AIRFLOW_SPARK_RUNNERS`` in
   ``src/debussy/orchestrator/airflow/integrations/aws.py``, building ``EmrServerlessStartJobOperator``.

A cloud-agnostic platform (Databricks...) gets a provider package of its own.
"""

from importlib import import_module
from types import ModuleType

from debussy.registry.providers import declared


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
