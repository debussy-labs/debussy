from debussy.core.contracts.actions import warehouse
from debussy.core.contracts.table import TimePartitioning
from debussy.core.contracts.tasks import TaskSpec
from debussy.core.model.motif import MotifBase
from debussy.pipeline.reverse_etl.protocols import PExecuteQueryMotif


class WarehouseQueryMotif(MotifBase, PExecuteQueryMotif):
    group_tasks = False
    destination_table = None

    def __init__(
        self,
        name=None,
        write_mode=None,
        create_mode=None,
        time_partitioning: TimePartitioning | None = None,
        partition: str | None = None,
        connection_id=None,
        **op_kw_args,
    ):
        super().__init__(name=name)

        self.write_mode = write_mode
        self.time_partitioning = time_partitioning
        self.partition = partition
        self.create_mode = create_mode
        self.connection_id = connection_id
        self.op_kw_args = op_kw_args

    def setup(self, sql_query, destination_table=None):
        self.sql_query = sql_query
        self.destination_table = destination_table
        return self

    def tasks(self):
        return [
            TaskSpec(
                name=self.name,
                action=warehouse.QUERY,
                params={
                    "sql": self.sql_query,
                    "destination_table": self.destination_table,
                    "write_mode": warehouse.check_write_mode(self.write_mode),
                    "create_mode": warehouse.check_create_mode(self.create_mode),
                    "partitioning": _partitioning(self.time_partitioning),
                    "partition": self.partition,
                    "connection_id": self.connection_id,
                    **self.op_kw_args,
                },
                templated={"sql", "destination_table", "partition"},
            )
        ]


def _partitioning(partitioning: TimePartitioning | None) -> dict | None:
    """The partitioning param of the warehouse actions."""
    if partitioning is None:
        return None
    return {
        "type": partitioning.type,
        "field": partitioning.field,
        "expiration_ms": partitioning.expiration_ms,
    }
