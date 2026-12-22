from debussy.core.contracts.actions import warehouse
from debussy.core.contracts.tasks import TaskSpec
from debussy.core.model.motif import MotifBase
from debussy.pipeline.data_ingestion.protocols import PCreateExternalTableMotif


class CreateExternalTableMotif(MotifBase, PCreateExternalTableMotif):
    group_tasks = False

    def __init__(self, connection_id=None, name=None) -> None:
        super().__init__(name=name)
        self.connection_id = connection_id

    def setup(
        self, source_bucket_uri_prefix: str, destination_project_dataset_table: str
    ):
        self.source_storage_uri_prefix = source_bucket_uri_prefix
        self.destination_table_uri = destination_project_dataset_table
        return self

    def tasks(self):
        return [
            TaskSpec(
                name=self.name,
                action=warehouse.CREATE_TABLE,
                params={
                    "table": self.destination_table_uri,
                    "external": {
                        "source_uri_prefix": self.source_storage_uri_prefix,
                        "format": "PARQUET",
                        "hive_partitioning": True,
                    },
                    "connection_id": self.connection_id,
                    # Hive partitioning finds new partitions by itself, so an
                    # existing external table is kept as it is.
                    "if_exists": "ignore",
                },
                templated={"table", "external"},
            )
        ]
