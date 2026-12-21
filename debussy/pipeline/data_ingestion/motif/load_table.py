import re
from typing import TYPE_CHECKING, Union

from debussy.core.contracts import types
from debussy.core.contracts.actions import warehouse
from debussy.core.contracts.table import Table
from debussy.core.contracts.tasks import TaskSpec
from debussy.core.model.motif import MotifBase

if TYPE_CHECKING:
    from google.cloud.bigquery.external_config import HivePartitioningOptions


# The key of each ``key=value`` directory of a Hive partition path.
HIVE_PARTITION_KEY = re.compile(r"(?:^|/)([^/=]+)=")


class LoadStorageToTableMotif(MotifBase):
    group_tasks = False

    def __init__(
        self,
        *,
        source_format: str,
        storage_partition: str,
        destination_partition: str,
        write_mode: str | None = None,
        create_mode: str | None = None,
        hive_partitioning_options: Union[dict, "HivePartitioningOptions", None] = None,
        table_definition: Table | None = None,
        schema_update_options=None,
        connection_id=None,
        name=None,
        **op_kw_args,
    ) -> None:
        super().__init__(name=name)
        self.source_format = source_format
        self.storage_partition = storage_partition
        self.destination_partition = destination_partition
        self.write_mode = write_mode
        self.create_mode = create_mode
        self.table_definition = table_definition
        self.hive_partitioning_options = hive_partitioning_options
        self.schema_update_options = schema_update_options
        self.connection_id = connection_id
        self.op_kw_args = op_kw_args

    def setup(self, source_storage_uri_prefix: str, destination_table_uri=None):
        self.source_uri = (
            f"{source_storage_uri_prefix}/{self.storage_partition}/*.parquet"
        )
        self.destination_table = destination_table_uri

    def tasks(self):
        schema = self.table_definition.columns()
        # The columns of the Hive partitions (_load_flag, _ts_window_start, ...) come
        # from the path, not from the file, so they are left out of the schema of the
        # load job. Other columns, such as _hash_key, are in the file and stay.
        partition_columns = set(HIVE_PARTITION_KEY.findall(self.storage_partition))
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
                    "type_system": types.ISO,
                    "write_mode": warehouse.check_write_mode(self.write_mode),
                    "create_mode": warehouse.check_create_mode(self.create_mode),
                    "schema_update_options": self.schema_update_options,
                    "connection_id": self.connection_id,
                    **self.op_kw_args,
                },
                templated={"table", "partition", "source_uris"},
            )
        ]


def _hive_prefix(options) -> str | None:
    """The source URI prefix of Hive partitioning options, in ``AUTO`` mode.

    The options are the REST dict or a google-cloud-bigquery
    ``HivePartitioningOptions``.
    """
    if not options:
        return None
    if hasattr(options, "to_api_repr"):
        options = options.to_api_repr()
    mode = options.get("mode", "AUTO")
    if mode != "AUTO":
        raise ValueError(f"Hive partitioning mode {mode!r}: only AUTO is supported")
    return options["sourceUriPrefix"]
