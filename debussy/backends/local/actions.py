"""What the local backend can run: its capabilities and named actions."""

import logging

from debussy.core.tasks import ActionRegistry, Capability

log = logging.getLogger(__name__)

#: The local backend runs Python in-process, one task after the other. It has
#: no scheduler and no engine-specific operators.
LOCAL_CAPABILITIES = frozenset(
    {Capability.TEMPLATING, Capability.XCOM, Capability.RETRIES}
)

#: Named actions, as Python callables called with the task's rendered params.
actions: ActionRegistry = ActionRegistry("local")


@actions.register("debussy.begin")
def begin(phase: str = "dag") -> None:
    """Marks the start of a pipeline."""
    log.info("Debussy %s begins", phase)


@actions.register("debussy.noop")
def noop(**_) -> None:
    """Does nothing; marks a point in the pipeline."""
