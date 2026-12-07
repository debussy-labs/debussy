from debussy.core import warehouse
from debussy.core.motif.motif_base import MotifBase
from debussy.core.tasks import TaskSpec
from debussy.provider.gcp.lakehouse import (
    BigQueryTable,
    GoogleCloudLakeHouseService,
)


class CreateBigQueryTableMotif(MotifBase):
    def __init__(self, gcp_conn_id, table: BigQueryTable, name=None):
        super().__init__(name=name)
        self.columns = GoogleCloudLakeHouseService.get_table_schema(table)
        resource = GoogleCloudLakeHouseService.get_table_resource(table)
        self.update_columns = resource["schema"]["fields"]
        self.partitioning = resource.get("partitioning")
        self.gcp_conn_id = gcp_conn_id

    def setup(self, table_uri):
        self.table_uri = table_uri

    def tasks(self):
        table = {"table": self.table_uri, "connection_id": self.gcp_conn_id}
        return [
            TaskSpec(
                name="create_empty_table",
                action=warehouse.CREATE_TABLE,
                params={
                    **table,
                    "columns": self.columns,
                    "partitioning": self.partitioning,
                    "if_exists": "log",
                },
            ),
            TaskSpec(
                name="update_table_resources",
                action=warehouse.UPDATE_TABLE,
                params={
                    **table,
                    "columns": self.update_columns,
                    "partitioning": self.partitioning,
                },
            ),
        ]
