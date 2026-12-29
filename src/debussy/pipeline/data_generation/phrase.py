"""The phrases of a data generation."""

from debussy.core.model.phrase import PhraseBase
from debussy.pipeline.data_generation.motif import GenerateDataMotif, PrepareTargetMotif


class PrepareTargetPhrase(PhraseBase):
    """Create the tables of the pipeline."""

    def __init__(self, prepare_target_motif: PrepareTargetMotif, name=None) -> None:
        super().__init__(name=name, motifs=[prepare_target_motif])


class GenerateDataPhrase(PhraseBase):
    """Write the rows of one table."""

    def __init__(self, generate_data_motif: GenerateDataMotif, name=None) -> None:
        super().__init__(name=name, motifs=[generate_data_motif])
