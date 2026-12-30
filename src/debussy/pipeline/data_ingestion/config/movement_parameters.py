"""The movement parameters of the data ingestion pipelines.

One movement per table, with its partitioning and raw table definition.
"""

from dataclasses import dataclass

from debussy.core.config.composition import MovementParametersBase
from debussy.core.contracts.table import Table
from debussy.core.deprecation import deprecated


@dataclass(frozen=True)
class BigQueryDataPartitioning:
    """Where a window's files go in the raw vault and its raw table partition.

    The files go to ``storage_partition_schema``, a folder under the movement's. The
    partition is the one of the raw table.
    """

    storage_partition_schema: str
    destination_partition: str

    @property
    def gcs_partition_schema(self) -> str:
        """The old name of ``storage_partition_schema``."""
        deprecated("gcs_partition_schema is now storage_partition_schema")
        return self.storage_partition_schema


@dataclass(frozen=True)
class TimePartitionedDataIngestionMovementParameters(MovementParametersBase):
    extract_connection_id: str
    data_partitioning: BigQueryDataPartitioning
    raw_table_definition: str or Table

    def __post_init__(self):
        if not isinstance(self.data_partitioning, BigQueryDataPartitioning):
            values = dict(self.data_partitioning)
            if "gcs_partition_schema" in values:
                if "storage_partition_schema" in values:
                    raise ValueError(
                        "Set data_partitioning.storage_partition_schema only: "
                        "gcs_partition_schema is its old name"
                    )
                deprecated(
                    "data_partitioning.gcs_partition_schema is deprecated: rename "
                    "it to storage_partition_schema (debussy migrate does). The "
                    "old name stops working in Debussy 3.0."
                )
                values["storage_partition_schema"] = values.pop("gcs_partition_schema")
            data_partitioning = BigQueryDataPartitioning(**values)
            # hack for frozen dataclass https://stackoverflow.com/a/54119384
            # overwriting data_partitioning with BigQueryDataPartitioning instance
            object.__setattr__(self, "data_partitioning", data_partitioning)
        if self.raw_table_definition is not None:
            self.load_raw_table_definition_attr(self.raw_table_definition)

    def load_raw_table_definition_attr(self, raw_table_definition):
        if isinstance(raw_table_definition, str):
            raw_table_definition = Table.load_from_file(self.raw_table_definition)
        elif isinstance(raw_table_definition, dict):
            raw_table_definition = Table.load_from_dict(
                self.raw_table_definition, f"The raw_table_definition of {self.name}"
            )
        else:
            raise TypeError("Invalid type for raw_table_definition.")
        object.__setattr__(self, "raw_table_definition", raw_table_definition)


@dataclass(frozen=True)
class BigQueryDataIngestionMovementParameters(
    TimePartitionedDataIngestionMovementParameters
):
    extraction_query: str


@dataclass(frozen=True)
class RdbmsDataIngestionMovementParameters(
    TimePartitionedDataIngestionMovementParameters
):
    extraction_query: str
    #: Fill missing raw table and column descriptions from the source at run time.
    descriptions: str = "definition"

    def __post_init__(self):
        super().__post_init__()
        if self.descriptions not in ("definition", "source"):
            raise ValueError(
                f"{self.name}: descriptions must be 'definition' or 'source'"
            )

    @classmethod
    def load_from_dict(cls, movement_data):
        return cls(**movement_data)
