"""The movements of a data generation."""

from debussy.core.lifecycle import EndPhrase, StartPhrase
from debussy.core.model.movement import MovementBase
from debussy.pipeline.data_generation.phrase import (
    GenerateDataPhrase,
    PrepareTargetPhrase,
)


class PrepareTargetMovement(MovementBase):
    """The first movement of a workflow: the tables the others write to."""

    def __init__(self, prepare_target_phrase: PrepareTargetPhrase, name=None) -> None:
        super().__init__(
            name=name, phrases=[StartPhrase(), prepare_target_phrase, EndPhrase()]
        )


class DataGenerationMovement(MovementBase):
    """The rows of one table."""

    def __init__(self, generate_data_phrase: GenerateDataPhrase, name=None) -> None:
        super().__init__(
            name=name, phrases=[StartPhrase(), generate_data_phrase, EndPhrase()]
        )
