from debussy.core.model.movement import (
    PIngestionSourceToRawVaultStoragePhrase,
)
from debussy.core.model.phrase import PExportDataToStorageMotif, PhraseBase


class IngestionSourceToRawVaultStoragePhrase(
    PhraseBase, PIngestionSourceToRawVaultStoragePhrase
):
    def __init__(
        self, export_data_to_storage_motif: PExportDataToStorageMotif, name=None
    ) -> None:
        self.export_data_to_storage_motif = export_data_to_storage_motif
        motifs = [self.export_data_to_storage_motif]
        super().__init__(name=name, motifs=motifs)

    def setup(self, destination_storage_uri):
        self.export_data_to_storage_motif.setup(
            destination_storage_uri=destination_storage_uri
        )
        return self
