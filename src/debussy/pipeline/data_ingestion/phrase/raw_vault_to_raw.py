from debussy.core.model.phrase import PhraseBase
from debussy.pipeline.data_ingestion.protocols import (
    PRawVaultStorageToDataWarehouseRawPhrase,
)


class RawVaultStorageLoadToDataWarehouseRawPhrase(
    PhraseBase, PRawVaultStorageToDataWarehouseRawPhrase
):
    def __init__(self, load_table_from_storage_motif, name=None):
        self.load_table_from_storage_motif = load_table_from_storage_motif
        motifs = [self.load_table_from_storage_motif]
        super().__init__(name=name, motifs=motifs)

    def setup(
        self, movement_parameters, source_storage_uri_prefix, datawarehouse_raw_uri
    ):
        self.load_table_from_storage_motif.setup(
            source_storage_uri_prefix=source_storage_uri_prefix,
            destination_table_uri=datawarehouse_raw_uri,
        )
