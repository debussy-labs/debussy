"""Shared query and export phrase builders for reverse ETL compositions."""

from debussy.core.contracts.actions import warehouse
from debussy.core.contracts.table import TimePartitioning
from debussy.core.model.composition import CompositionBase
from debussy.pipeline.reverse_etl.motif.warehouse_extract import extract_motif
from debussy.pipeline.reverse_etl.motif.warehouse_query import WarehouseQueryMotif
from debussy.pipeline.reverse_etl.movement_parameters import OutputConfig
from debussy.pipeline.reverse_etl.phrase.reverse_etl_to_storage import (
    DataWarehouseReverseEtlToTempToStoragePhrase,
)
from debussy.pipeline.reverse_etl.phrase.warehouse_to_reverse_etl import (
    DataWarehouseToReverseEtlPhrase,
)


class ReverseEtlBase(CompositionBase):
    """Build the warehouse and export phrases shared by reverse ETL destinations."""

    def data_warehouse_raw_to_reverse_etl_phrase(
        self, partition_type, partition_field, connection_id
    ) -> DataWarehouseToReverseEtlPhrase:
        """Build the query that replaces the run date's partition."""
        time_partitioning = TimePartitioning(type=partition_type, field=partition_field)

        query_motif = WarehouseQueryMotif(
            name="query_to_reverse_etl_table",
            # The run replaces its own partition (the logical date's), so a
            # rerun does not add the same rows again.
            write_mode="truncate",
            create_mode="if_needed",
            time_partitioning=time_partitioning,
            partition=warehouse.logical_date_partition(partition_type),
            connection_id=connection_id,
        )

        phrase = DataWarehouseToReverseEtlPhrase(dw_to_reverse_etl_motif=query_motif)
        return phrase

    def data_warehouse_reverse_etl_to_storage_phrase(
        self, destination_config: OutputConfig, connection_id
    ) -> DataWarehouseReverseEtlToTempToStoragePhrase:
        """Build the temporary-table query and storage export."""
        query_motif = WarehouseQueryMotif(
            name="reverse_etl_table_to_temp_table",
            write_mode="truncate",
            create_mode="if_needed",
            connection_id=connection_id,
        )

        export_motif = extract_motif(
            destination_config,
            name="export_temp_table_to_storage",
            connection_id=connection_id,
        )

        phrase = DataWarehouseReverseEtlToTempToStoragePhrase(
            name="DataWarehouseReverseEtlToTempToStoragePhrase",
            datawarehouse_reverse_etl_to_temp_table_motif=query_motif,
            export_temp_table_to_storage_motif=export_motif,
        )
        return phrase
