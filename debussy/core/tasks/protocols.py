from collections.abc import Sequence
from typing import Protocol, runtime_checkable

from debussy.core.tasks.spec import TaskSpec


@runtime_checkable
class PTaskMotif(Protocol):
    """A motif that describes its work as orchestrator-neutral tasks.

    Any orchestrator can run such a motif. A motif that only has ``build()`` builds
    Airflow tasks directly, so only the Airflow orchestrator can run it.
    """

    name: str

    def tasks(self) -> Sequence[TaskSpec]:
        """The motif's tasks, in the order they run."""
        ...
