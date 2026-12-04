"""What the local orchestrator can run: its capabilities and named actions."""

import logging
from datetime import UTC, datetime

from debussy.core.tasks import ActionRegistry, Capability, RunContext
from debussy.engine.pandas.rdbms import rdbms_to_storage
from debussy.engine.pandas.reverse_etl import storage_to_rdbms
from debussy.provider import nocloud
from debussy.provider.gcp import bigquery, dataproc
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


def _bigquery(name: str):
    """The ``bigquery.<name>`` action: on the DuckDB warehouse of
    ``debussy.provider.nocloud`` when one is set, else on BigQuery."""

    def action(**params):
        if nocloud.warehouse_path():
            from debussy.provider.nocloud import warehouse

            return getattr(warehouse, name)(**params)
        return getattr(bigquery, name)(**params)

    action.__name__ = name
    action.__doc__ = getattr(bigquery, name).__doc__
    return action


# Google Cloud (debussy.provider.gcp), or no cloud for BigQuery, and the pandas
# engine. The client
# libraries and DuckDB are imported only when an action runs, so registering
# them needs no extra.
for _name, _action in (
    ("bigquery.insert_job", _bigquery("insert_job")),
    ("bigquery.create_table", _bigquery("create_table")),
    ("bigquery.update_table", _bigquery("update_table")),
    ("dataproc.create_cluster", dataproc.create_cluster),
    ("dataproc.submit_job", dataproc.submit_job),
    ("dataproc.delete_cluster", dataproc.delete_cluster),
    ("dataproc.create_batch", dataproc.create_batch),
    ("rdbms.to_storage", rdbms_to_storage),
    ("storage.to_rdbms", storage_to_rdbms),
    ("storage.to_storage", copy_file),
):
    actions.register(_name, _action)
