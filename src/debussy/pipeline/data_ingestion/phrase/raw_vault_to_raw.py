from debussy.core.model.phrase import PhraseBase
from debussy.pipeline.data_ingestion.config.movement_parameters import (
    RdbmsDataIngestionMovementParameters,
)
from debussy.pipeline.data_ingestion.motif.source_descriptions import (
    SourceDescriptionsMotif,
)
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
        if (
            isinstance(movement_parameters, RdbmsDataIngestionMovementParameters)
            and movement_parameters.descriptions == "source"
        ):
            self.add_motif(
                SourceDescriptionsMotif(movement_parameters, datawarehouse_raw_uri)
            )
