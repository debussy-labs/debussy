"""What the local backend can run: its capabilities and named actions."""

import logging
from datetime import UTC, datetime

from debussy.core.tasks import ActionRegistry, Capability, RunContext

log = logging.getLogger(__name__)

#: The local backend runs Python in-process, one task after the other. It has
#: no scheduler and no engine-specific operators.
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
    like the Airflow backend's ``StartOperator``."""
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


# The Google Cloud actions register themselves on import.
from debussy.backends.local import gcp  # noqa: E402,F401
