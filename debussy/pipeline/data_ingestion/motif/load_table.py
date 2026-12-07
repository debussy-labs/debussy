import re
from typing import TYPE_CHECKING, Union

from debussy.core import warehouse
from debussy.core.entities.table import BigQueryTable
from debussy.core.motif.motif_base import MotifBase
from debussy.core.tasks import TaskSpec
from debussy.provider.gcp.lakehouse import GoogleCloudLakeHouseService

if TYPE_CHECKING:
    from google.cloud.bigquery.external_config import HivePartitioningOptions


# The key of each ``key=value`` directory of a Hive partition path.
HIVE_PARTITION_KEY = re.compile(r"(?:^|/)([^/=]+)=")


class LoadGcsToBigQueryHivePartitionMotif(MotifBase):
    group_tasks = False

    def __init__(
        self,
        *,
        source_format: str,
        gcs_partition: str,
        destination_partition: str,
        write_disposition: str | None = None,
        create_disposition: str | None = None,
        hive_partitioning_options: Union[dict, "HivePartitioningOptions", None] = None,
        table_definition: BigQueryTable | None = None,
        schema_update_options=None,
        gcp_conn_id="google_cloud_default",
        name=None,
        **op_kw_args,
    ) -> None:
        super().__init__(name=name)
        self.source_format = source_format
        self.gcs_partition = gcs_partition
        self.destination_partition = destination_partition
        self.write_disposition = write_disposition
        self.create_disposition = create_disposition
        self.table_definition = table_definition
        self.hive_partitioning_options = hive_partitioning_options
        self.schema_update_options = schema_update_options
        self.gcp_conn_id = gcp_conn_id
        self.op_kw_args = op_kw_args

    def setup(self, source_storage_uri_prefix: str, destination_table_uri=None):
        self.source_uri = f"{source_storage_uri_prefix}/{self.gcs_partition}/*.parquet"
        self.destination_table = destination_table_uri

    def tasks(self):
        schema = GoogleCloudLakeHouseService.get_table_schema(self.table_definition)
        # The columns of the Hive partitions (_load_flag, _ts_window_start, ...) come
        # from the path, not from the file, so they are left out of the schema of the
        # load job. Other columns, such as _hash_key, are in the file and stay.
        partition_columns = set(HIVE_PARTITION_KEY.findall(self.gcs_partition))
        columns = [field for field in schema if field["name"] not in partition_columns]
        return [
            TaskSpec(
                name=self.name,
                action=warehouse.LOAD,
                params={
                    "table": self.destination_table,
                    "partition": self.destination_partition,
                    "source_uris": [self.source_uri],
                    "source_format": self.source_format,
                    "hive_partitioning_prefix": _hive_prefix(
                        self.hive_partitioning_options
                    ),
                    "columns": columns,
                    "write_mode": warehouse.mode(self.write_disposition),
                    "create_mode": warehouse.mode(self.create_disposition),
                    "schema_update_options": self.schema_update_options,
                    "connection_id": self.gcp_conn_id,
                    **self.op_kw_args,
                },
                templated={"table", "partition", "source_uris"},
            )
        ]


def _hive_prefix(options) -> str | None:
    """The source URI prefix of Hive partitioning options (the REST dict or a
    google-cloud-bigquery ``HivePartitioningOptions``), in ``AUTO`` mode."""
    if not options:
        return None
    if hasattr(options, "to_api_repr"):
        options = options.to_api_repr()
    mode = options.get("mode", "AUTO")
    if mode != "AUTO":
        raise ValueError(f"Hive partitioning mode {mode!r}: only AUTO is supported")
    return options["sourceUriPrefix"]
