"""What the local orchestrator can run: its capabilities and named actions."""

import logging
from datetime import UTC, datetime

from debussy.core.config.loading import import_object
from debussy.core.contracts.actions import spark as spark_actions
from debussy.core.contracts.tasks import ActionRegistry, Capability, RunContext
from debussy.engine.pandas.rdbms import rdbms_to_storage
from debussy.engine.pandas.reverse_etl import storage_to_rdbms
from debussy.provider import declared, spark, staged_credentials, warehouses
from debussy.provider.storage import copy_file

log = logging.getLogger(__name__)

#: The local orchestrator runs Python in-process, one task after the other. It has
#: no scheduler and no orchestrator-specific operators.
LOCAL_CAPABILITIES = frozenset(
    {Capability.TEMPLATING, Capability.XCOM, Capability.RETRIES}
)

#: Named actions, as Python callables called with the task's rendered params.
#: An action with a ``run_context`` parameter also gets the task's
#: ``RunContext``.
actions: ActionRegistry = ActionRegistry("local")


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


@actions.register("debussy.begin")
def begin(phase: str = "dag", run_context: RunContext | None = None) -> dict:
    """Marks the start of a pipeline or phase and returns the run's dates,
    like the Airflow orchestrator's ``StartOperator``."""
    log.info("Debussy %s begins", phase)
    dates = {"current_date": datetime.now(UTC).isoformat()}
    if run_context is not None:
        dates = {
            "logical_date": _iso(run_context.logical_date),
            "data_interval_start": _iso(run_context.data_interval_start),
            "data_interval_end": _iso(run_context.data_interval_end),
            **dates,
        }
    return dates


@actions.register("debussy.noop")
def noop(**_) -> None:
    """Does nothing; marks a point in the pipeline."""


def _warehouse(name: str):
    """The ``warehouse.<name>`` action (``debussy.core.contracts.actions.warehouse``), run by
    the configured warehouse's provider (``debussy.provider.warehouses``)."""

    def action(**params):
        implementation = warehouses.implementation(warehouses.local_warehouse())
        return getattr(implementation, name)(**params)

    action.__name__ = name
    action.__doc__ = f"warehouse.{name} on the configured warehouse."
    return action


# The warehouse actions and the pandas engine. The client libraries and DuckDB
# are imported only when an action runs, so registering them needs no extra.
for _name, _action in (
    ("warehouse.create_table", _warehouse("create_table")),
    ("warehouse.update_table", _warehouse("update_table")),
    ("warehouse.load", _warehouse("load")),
    ("warehouse.query", _warehouse("query")),
    ("warehouse.extract", _warehouse("extract")),
    ("rdbms.to_storage", rdbms_to_storage),
    ("storage.to_rdbms", storage_to_rdbms),
    ("storage.to_storage", copy_file),
    ("credentials.stage", staged_credentials.stage),
    ("credentials.delete", staged_credentials.delete),
):
    actions.register(_name, _action)


def _spark(name: str):
    """The ``spark.*`` action ``name`` (``debussy.core.contracts.actions.spark``), run by the
    runner its params name (``debussy.provider.spark``)."""

    def action(runner: str, **params):
        return spark.run(name, runner, **params)

    action.__name__ = name.rpartition(".")[2]
    action.__doc__ = f"{name} on the runner the params name."
    return action


for _name in spark_actions.ACTIONS:
    actions.register(_name, _spark(_name))

# The actions each provider declares (``debussy.provider``).
for _name, _path in declared("LOCAL_ACTIONS").items():
    actions.register(_name, import_object(_path))
