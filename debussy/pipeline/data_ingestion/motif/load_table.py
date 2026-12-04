import re
from typing import TYPE_CHECKING, Union

from debussy.core.entities.table import BigQueryTable
from debussy.core.motif.motif_base import MotifBase
from debussy.core.service.lakehouse.bigquery_job import BigQueryJobMixin
from debussy.core.service.lakehouse.google_cloud import GoogleCloudLakeHouseService
from debussy.core.tasks import TaskSpec

if TYPE_CHECKING:
    from google.cloud.bigquery.external_config import HivePartitioningOptions


# The key of each ``key=value`` directory of a Hive partition path.
HIVE_PARTITION_KEY = re.compile(r"(?:^|/)([^/=]+)=")


class LoadGcsToBigQueryHivePartitionMotif(MotifBase, BigQueryJobMixin):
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
        self.destination_table = f"{destination_table_uri}${self.destination_partition}"

    def tasks(self):
        schema = GoogleCloudLakeHouseService.get_table_schema(self.table_definition)
        # The columns of the Hive partitions (_load_flag, _ts_window_start, ...) come
        # from the path, not from the file, so they are left out of the schema of the
        # load job. Other columns, such as _hash_key, are in the file and stay.
        partition_columns = set(HIVE_PARTITION_KEY.findall(self.gcs_partition))
        schema = {
            "fields": [
                field for field in schema if field["name"] not in partition_columns
            ]
        }
        return [
            TaskSpec(
                name=self.name,
                action="bigquery.insert_job",
                params={
                    "configuration": self.load_configuration(
                        destination_table=self.destination_table,
                        source_uris=self.source_uri,
                        source_format=self.source_format,
                        write_disposition=self.write_disposition,
                        create_disposition=self.create_disposition,
                        schema=schema,
                        schema_update_options=self.schema_update_options,
                        hive_partitioning_options=self.hive_partitioning_options,
                    ),
                    "gcp_conn_id": self.gcp_conn_id,
                    **self.op_kw_args,
                },
                templated={"configuration"},
            )
        ]
