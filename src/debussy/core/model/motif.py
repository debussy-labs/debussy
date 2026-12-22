"""The motif model: the contract of a motif and its base class.

A motif builds a group of tasks inside a phrase.
"""

from abc import ABC
from typing import Protocol, TypeVar

import inject

from debussy.core.config.composition import ConfigComposition
from debussy.core.contracts.workflow import PMotifGroup, PWorkflowService

ConfigCompositionType = TypeVar("ConfigCompositionType", bound=ConfigComposition)


class PMotif(Protocol):
    """What a motif offers: building its tasks inside a phrase."""

    name: str
    workflow_service: PWorkflowService

    @property
    def config(self) -> ConfigCompositionType:
        """The configuration of the composition."""
        pass

    def play(self, *args, **kwargs) -> PMotifGroup:
        """Build the motif: the same as ``build``.

        The two names do the same.
        """
        pass

    def build(self, dag, phrase_group) -> PMotifGroup:
        """Build the motif's tasks in ``phrase_group`` and return the motif's group."""
        pass


class MotifBase(PMotif, ABC):
    """Base class of every motif.

    A motif either describes its work as orchestrator-neutral tasks, by defining
    ``tasks()`` (see ``debussy.core.contracts.tasks.PTaskMotif``), or overrides
    ``build()`` to build orchestrator-specific tasks itself. Only motifs with
    ``tasks()`` can run on any orchestrator.
    """

    #: Whether ``build()`` puts the tasks from ``tasks()`` in a group named
    #: after the motif. A motif with a single task can set it to False to build
    #: that task directly in the phrase.
    group_tasks = True

    @inject.params(config=ConfigComposition, workflow_service=PWorkflowService)
    def __init__(
        self,
        *,
        workflow_service: PWorkflowService,
        config: ConfigComposition,
        name=None,
    ) -> None:
        """Set the name, which defaults to the class name.

        ``config`` and ``workflow_service`` are injected.
        """
        self.workflow_service = workflow_service
        self._config = config
        self.name = name or self.__class__.__name__

    @property
    def config(self) -> ConfigCompositionType:
        """The configuration of the composition."""
        return self._config

    def play(self, *args, **kwargs):
        """Alias of ``build``.

        The two names do the same; ``build`` has the code.
        """
        return self.build(*args, **kwargs)

    def build(self, workflow_dag, phrase_group) -> PMotifGroup:
        """Build the tasks of ``tasks()`` in ``phrase_group``.

        Returns the motif's group. Raises ``NotImplementedError`` when the motif defines
        neither ``tasks()`` nor its own ``build()``. The tasks go in a group named after
        the motif only when ``group_tasks`` is true.
        """
        tasks = getattr(self, "tasks", None)
        if tasks is None:
            raise NotImplementedError(
                f"{type(self).__name__} must define tasks() or override build()"
            )
        return self.workflow_service.build_tasks(
            group_id=self.name,
            specs=tasks(),
            workflow_dag=workflow_dag,
            phrase_group=phrase_group,
            grouped=self.group_tasks,
        )
