from debussy.core.contracts.actions import storage
from debussy.core.contracts.tasks import TaskSpec
from debussy.core.deprecation import deprecated
from debussy.core.model.motif import MotifBase
from debussy.pipeline.reverse_etl.protocols import PStorageToRdbmsMotif
from debussy.registry.providers import DEFAULT_DATABASE


class StorageToRdbmsQueryMotif(MotifBase, PStorageToRdbmsMotif):
    """Load the file the reverse ETL exported into a database table.

    It is the ``storage.to_rdbms`` action. On Airflow it is ``StorageToRdbmsOperator``
    (provider hooks); locally ``debussy.engine.pandas.reverse_etl``.

    ``connection`` is a connection id (an Airflow connection on Airflow,
    ``DEBUSSY__CONNECTION__<ID>`` locally) or a secret URI. ``storage_conn_id``
    reads the files from Cloud Storage. ``batch_size`` is the number of rows
    read and written at a time (the engine's default when None).

    The storage URI may name many files with ``*`` in the file name: the
    warehouse's sharded export.
    """

    group_tasks = False
    destination_table = None

    def __init__(
        self,
        connection: str,
        destination_table: str,
        rdbms_type: str = DEFAULT_DATABASE,
        storage_conn_id: str | None = None,
        file_format: str = "csv",
        field_delimiter: str = ",",
        batch_size: int | None = None,
        name=None,
        **kwargs,
    ):
        if "gcp_conn_id" in kwargs:
            deprecated(
                f"{type(self).__name__}: gcp_conn_id is now storage_conn_id; "
                "the old name stops working in 3.0"
            )
            storage_conn_id = storage_conn_id or kwargs.pop("gcp_conn_id")
        super().__init__(name=name, **kwargs)
        self.connection = connection
        self.destination_table = destination_table
        self.rdbms_type = rdbms_type
        self.storage_conn_id = storage_conn_id
        self.file_format = file_format
        self.field_delimiter = field_delimiter
        self.batch_size = batch_size

    def setup(self, storage_uri_prefix=None):
        self.storage_file_uri = storage_uri_prefix
        return self

    def tasks(self):
        return [
            TaskSpec(
                name=self.name,
                action=storage.TO_RDBMS,
                params={
                    "storage_file_uri": self.storage_file_uri,
                    "table_name": self.destination_table,
                    "connection": self.connection,
                    "rdbms_type": self.rdbms_type,
                    "storage_conn_id": self.storage_conn_id,
                    "file_format": self.file_format,
                    "field_delimiter": self.field_delimiter,
                    "batch_size": self.batch_size,
                },
                templated={"storage_file_uri", "table_name"},
            )
        ]
