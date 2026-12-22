"""The phrase model: the contract of a phrase and its base class.

A phrase chains its motifs in order, in one group.
"""

from collections.abc import Sequence
from typing import Protocol

import inject

from debussy.core.config.composition import ConfigComposition
from debussy.core.contracts.workflow import PPhraseGroup, PWorkflowService
from debussy.core.model.motif import PMotif


class PPhrase(Protocol):
    """What a phrase offers: building its motifs in a movement."""

    motifs: Sequence[PMotif]

    def build(self, dag, parent_task_group) -> PPhraseGroup:
        """Build the phrase's group in ``dag``, under ``parent_task_group``."""
        pass


class PhraseBase(PPhrase):
    """Base class of every phrase.

    It builds a phrase group and chains its motifs in order.
    """

    @inject.params(config=ConfigComposition, workflow_service=PWorkflowService)
    def __init__(
        self,
        *,
        config: ConfigComposition,
        workflow_service: PWorkflowService,
        motifs: Sequence[PMotif] = None,
        name=None,
    ) -> None:
        """Keep the motifs and the name, which defaults to the class name.

        ``motifs`` defaults to an empty list. ``config`` and ``workflow_service`` are
        injected.
        """
        self.name = name or self.__class__.__name__
        self.config = config
        self.motifs = motifs or []
        self.workflow_service = workflow_service

    def add_motif(self, motif):
        """Append ``motif`` after the motifs of the phrase."""
        self.motifs.append(motif)

    def play(self, *args, **kwargs):
        """Alias of ``build``.

        The two names do the same; ``build`` has the code.
        """
        return self.build(*args, **kwargs)

    def build(self, workflow_dag, movement_group):
        """Build the phrase's group and chain its motifs in order.

        Each motif is built in the group and runs after the one before it. Returns the
        phrase group. The phrase needs at least one motif.
        """
        phrase_group = self.workflow_service.phrase_group(
            group_id=self.name, workflow_dag=workflow_dag, movement_group=movement_group
        )
        current_task = self.motifs[0].build(workflow_dag, phrase_group)
        for motif in self.motifs[1:]:
            motif_task = motif.build(workflow_dag, phrase_group)
            self.workflow_service.chain_tasks(current_task, motif_task)
            current_task = motif_task
        return phrase_group
