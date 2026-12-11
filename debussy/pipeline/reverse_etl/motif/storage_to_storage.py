from debussy.core.contracts.actions import storage
from debussy.core.contracts.tasks import Capability, TaskSpec
from debussy.core.model.motif import MotifBase

#: Destination types of ``storage.to_storage``.
DESTINATION_TYPES = ("gcs", "s3", "azure_blob", "adls", "sftp", "local")
#: Destination types with no local implementation yet (no
#: ``debussy.provider.cloud.aws`` or ``debussy.provider.cloud.azure``): Airflow only.
AIRFLOW_ONLY = frozenset({"s3", "azure_blob", "adls"})


class StorageToStorageMotif(MotifBase):
    """Copy the exported file to its destination: the ``storage.to_storage``
    action, with plain params.

    * ``gcs``: ``destination_uri`` is the object ``gs://<bucket>/<name>``. The
      copy runs with the credentials of ``destination_connection_id``, which
      must also read the exported file.
    * ``s3``: ``destination_uri`` is the folder ``s3://<bucket>/<folder>``;
      the file keeps its name.
    * ``azure_blob``: ``destination_uri`` is the folder
      ``wasbs://<container>@<account>.blob.core.windows.net/<folder>``; the
      file keeps its name.
    * ``adls``: ``destination_uri`` is the folder
      ``abfss://<file system>@<account>.dfs.core.windows.net/<folder>``; the
      file keeps its name.
    * ``sftp``: ``destination_uri`` is the remote folder; the file keeps its
      name.
    * ``local``: ``destination_uri`` is a file path on the machine that runs
      the task.

    Except for ``gcs``, ``gcp_conn_id`` reads the exported file and
    ``destination_connection_id`` writes it (an AWS, Azure Blob, Azure Data
    Lake or SFTP connection; unused for ``local``).

    On Airflow each type is a provider transfer operator, or
    ``StorageToStorageOperator`` on the providers' hooks where there is none
    (``adls``). Locally it is ``debussy.provider.routing.storage.copy_file``, for
    ``gcs``, ``sftp`` and ``local``; ``s3``, ``azure_blob`` and ``adls`` run
    on Airflow only for now.
    """

    group_tasks = False

    def __init__(
        self,
        *,
        destination_type: str,
        destination_uri: str,
        destination_connection_id: str | None = None,
        gcp_conn_id: str | None = None,
        name=None,
        **kwargs,
    ) -> None:
        super().__init__(name=name, **kwargs)
        destination_type = destination_type.lower()
        if destination_type not in DESTINATION_TYPES:
            raise ValueError(
                f"Unsupported destination_type {destination_type!r}: use "
                f"{', '.join(DESTINATION_TYPES)}"
            )
        self.destination_type = destination_type
        self.destination_uri = destination_uri
        self.destination_connection_id = destination_connection_id
        self.gcp_conn_id = gcp_conn_id

    def setup(self, storage_uri_prefix):
        self.source_uri = storage_uri_prefix

    def tasks(self):
        return [
            TaskSpec(
                name=self.name,
                action=storage.TO_STORAGE,
                params={
                    "source_uri": self.source_uri,
                    "destination_uri": self.destination_uri,
                    "destination_type": self.destination_type,
                    "destination_connection_id": self.destination_connection_id,
                    "gcp_conn_id": self.gcp_conn_id,
                },
                templated={"source_uri", "destination_uri"},
                requires=(
                    {Capability.NATIVE_OPERATOR}
                    if self.destination_type in AIRFLOW_ONLY
                    else set()
                ),
            )
        ]
