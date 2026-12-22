"""The start and end of every pipeline.

The first and last tasks of each workflow, whatever the pipeline type.

Every composition begins with ``StartPhrase`` (``StartMotif``) and ends with
``EndPhrase`` (``EndMotif``). Their tasks use two actions that every
orchestrator implements: ``debussy.begin`` (returns the run's dates as the
task's result) and ``debussy.noop`` (does nothing; a join point).
"""

import dataclasses
import logging
from typing import Protocol

from debussy.core.contracts.tasks import TaskSpec
from debussy.core.model.motif import MotifBase
from debussy.core.model.phrase import PhraseBase, PPhrase

#: The first task of a phase: returns the run's dates.
BEGIN = "debussy.begin"
#: A task that does nothing.
NOOP = "debussy.noop"

#: Every lifecycle action.
ACTIONS = (BEGIN, NOOP)


def begin_task(phase: str) -> TaskSpec:
    """The first task of a phase, which returns the run's dates (``BEGIN``)."""
    return TaskSpec(name=f"begin_{phase}", action=BEGIN, params={"phase": phase})


def log_input(**kwargs):
    """Log the pipeline's input (its composition config)."""
    logging.info(kwargs)


class StartMotif(MotifBase):
    """Marks the start of a pipeline and logs its configuration.

    In a pipeline built per movement (``pipeline.split_by_movement``), each
    workflow logs the configuration with its own movement only.
    """

    _workflow_id: str | None = None

    def build(self, workflow_dag, phrase_group):
        """Note the workflow's id, then build the tasks."""
        self._workflow_id = getattr(workflow_dag, "dag_id", None)
        return super().build(workflow_dag, phrase_group)

    def tasks(self):
        return [
            TaskSpec(name="begin_dag", action=BEGIN, params={"phase": "dag"}),
            TaskSpec(
                name="log_input",
                action=log_input,
                params={"config": self.logged_config()},
            ),
        ]

    def logged_config(self):
        """The configuration to log: one movement's in a workflow per movement."""
        config = self.config
        pipeline = getattr(config, "pipeline", None)
        if not (pipeline and pipeline.split_by_movement and self._workflow_id):
            return config
        movement = self._workflow_id.removeprefix(f"{pipeline.id}.")
        return dataclasses.replace(
            config,
            movements_parameters=[
                parameters
                for parameters in config.movements_parameters
                if parameters.name == movement
            ],
        )


class EndMotif(MotifBase):
    """Marks the end of a pipeline."""

    group_tasks = False

    def tasks(self):
        return [TaskSpec(name=self.name, action=NOOP)]


class PStartPhrase(PPhrase, Protocol):
    pass


class PEndPhrase(PPhrase, Protocol):
    pass


class StartPhrase(PhraseBase):
    def __init__(self, start_motif=None, name=None) -> None:
        self.start_motif = start_motif or StartMotif()
        super().__init__(name=name, motifs=[self.start_motif])


class EndPhrase(PhraseBase):
    def __init__(self, end_motif=None, name=None) -> None:
        self.end_motif = end_motif or EndMotif()
        super().__init__(name=name, motifs=[self.end_motif])
