from debussy.core import warehouse
from debussy.core.entities.table import BigQueryTable
from debussy.core.motif.motif_base import MotifBase
from debussy.core.tasks import TaskSpec


class CreateBigQueryTableMotif(MotifBase):
    def __init__(self, gcp_conn_id, table: BigQueryTable, name=None):
        super().__init__(name=name)
        self.columns = table.columns()
        self.partitioning = table.partitioning_dict()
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
                    "columns": self.columns,
                    "partitioning": self.partitioning,
                },
            ),
        ]
