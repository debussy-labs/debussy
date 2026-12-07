from debussy.core import warehouse
from debussy.core.motif.motif_base import MotifBase
from debussy.core.phrase.protocols import PExecuteQueryMotif
from debussy.core.tasks import TaskSpec
from debussy.provider.gcp.bigquery.jobs import BigQueryTimePartitioning


class BigQueryQueryJobMotif(MotifBase, PExecuteQueryMotif):
    group_tasks = False
    destination_table = None

    def __init__(
        self,
        name=None,
        write_mode=None,
        create_mode=None,
        time_partitioning: BigQueryTimePartitioning | None = None,
        gcp_conn_id="google_cloud_default",
        **op_kw_args,
    ):
        super().__init__(name=name)

        self.write_mode = write_mode
        self.time_partitioning = time_partitioning
        self.create_mode = create_mode
        self.gcp_conn_id = gcp_conn_id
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
                    "connection_id": self.gcp_conn_id,
                    **self.op_kw_args,
                },
                templated={"sql", "destination_table"},
            )
        ]


def _partitioning(partitioning: BigQueryTimePartitioning | None) -> dict | None:
    """The neutral partitioning of a ``BigQueryTimePartitioning``."""
    if partitioning is None:
        return None
    return {
        "type": partitioning.type,
        "field": partitioning.field,
        "expiration_ms": partitioning.expiration_ms,
    }
