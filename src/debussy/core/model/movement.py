"""The movement model: the contract of a movement and its base class.

A movement chains its phrases in order, in one group.
"""

from collections.abc import Sequence
from typing import Protocol

import inject

from debussy.core.config.composition import ConfigComposition
from debussy.core.contracts.workflow import PMovementGroup, PWorkflowService
from debussy.core.model.phrase import PPhrase


class PMovement(Protocol):
    """What a movement offers: building its phrases in a workflow."""

    name: str
    phrases: Sequence[PPhrase]
    workflow_service: PWorkflowService

    def play(self, *args, **kwargs):
        """Build the movement: the same as ``build``.

        The two names do the same.
        """
        pass

    def build(self, dag) -> PMovementGroup:
        """Build the movement's group in the workflow ``dag``."""
        pass


class MovementBase(PMovement):
    """Base class of every movement.

    It builds a movement group and chains its phrases in order. ``config`` and
    ``workflow_service`` are injected.
    """

    @inject.params(config=ConfigComposition, workflow_service=PWorkflowService)
    def __init__(
        self,
        *,
        config: ConfigComposition,
        workflow_service: PWorkflowService,
        phrases: Sequence[PPhrase],
        name=None,
    ) -> None:
        """Keep the phrases and the name, which defaults to the class name."""
        self.name = name or self.__class__.__name__
        self.config = config
        self.phrases = phrases
        self.workflow_service = workflow_service

    def play(self, *args, **kwargs):
        """Alias of ``build``.

        The two names do the same; ``build`` has the code.
        """
        return self.build(*args, **kwargs)

    def build(self, workflow_dag) -> PMovementGroup:
        """Build the movement's group and chain its phrases in order.

        Each phrase is built in the group and runs after the one before it. Returns the
        movement group. The movement needs at least one phrase.
        """
        movement_group = self.workflow_service.movement_group(
            group_id=self.name, workflow_dag=workflow_dag
        )
        current_task_group = self.phrases[0].build(workflow_dag, movement_group)

        for phrase in self.phrases[1:]:
            phrase_task_group = phrase.build(workflow_dag, movement_group)
            self.workflow_service.chain_tasks(current_task_group, phrase_task_group)
            current_task_group = phrase_task_group
        return movement_group
