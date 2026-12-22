from debussy.core.contracts import types
from debussy.core.contracts.actions import warehouse
from debussy.core.contracts.table import Table
from debussy.core.contracts.tasks import TaskSpec
from debussy.core.model.motif import MotifBase


class CreateTableMotif(MotifBase):
    def __init__(self, connection_id, table: Table, name=None):
        super().__init__(name=name)
        self.columns = table.columns()
        self.partitioning = table.partitioning_dict()
        self.connection_id = connection_id

    def setup(self, table_uri):
        self.table_uri = table_uri

    def tasks(self):
        table = {"table": self.table_uri, "connection_id": self.connection_id}
        return [
            TaskSpec(
                name="create_empty_table",
                action=warehouse.CREATE_TABLE,
                params={
                    **table,
                    "columns": self.columns,
                    "type_system": types.ISO,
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
                    "type_system": types.ISO,
                    "partitioning": self.partitioning,
                },
            ),
        ]
