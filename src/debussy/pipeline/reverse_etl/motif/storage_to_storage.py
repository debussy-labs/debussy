from debussy.core.contracts.actions import storage
from debussy.core.contracts.tasks import Capability, TaskSpec
from debussy.core.deprecation import deprecated
from debussy.core.model.motif import MotifBase
from debussy.routing.storage import check_destination_type, local_destination_types

#: The destination types whose ``destination_uri`` is the file's; for the others it is a
#: folder.
FILE_DESTINATIONS = ("gcs", "local")


def airflow_only(destination_type: str) -> bool:
    """Whether no provider copies to ``destination_type`` on local runs yet.

    See ``debussy.routing.storage.local_destination_types``.
    """
    return destination_type not in local_destination_types()


class StorageToStorageMotif(MotifBase):
    """Copy the exported file to its destination.

    It is the ``storage.to_storage`` action, with plain params. ``destination_type`` is
    ``local`` or a type a provider declares in ``STORAGE_DESTINATIONS``. Debussy's own:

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

    For a type of another distribution's provider, ``destination_uri`` is a folder.

    Except for ``gcs``, ``storage_conn_id`` reads the exported file and
    ``destination_connection_id`` writes it (an AWS, Azure Blob, Azure Data
    Lake or SFTP connection; unused for ``local``).

    On Airflow each type is a provider transfer operator, or
    ``StorageToStorageOperator`` on the providers' hooks where there is none
    (``adls``, or a source outside Cloud Storage). A type with no Airflow integration
    runs its local copy in the task. Locally it is
    ``debussy.routing.storage.copy_file``, for every type but
    ``azure_blob``, which runs on Airflow only for now.
    """

    group_tasks = False

    def __init__(
        self,
        *,
        destination_type: str,
        destination_uri: str,
        destination_connection_id: str | None = None,
        storage_conn_id: str | None = None,
        name=None,
        **kwargs,
    ) -> None:
        if "gcp_conn_id" in kwargs:
            deprecated(
                f"{type(self).__name__}: gcp_conn_id is now storage_conn_id; "
                "the old name stops working in 3.0"
            )
            storage_conn_id = storage_conn_id or kwargs.pop("gcp_conn_id")
        super().__init__(name=name, **kwargs)
        destination_type = destination_type.lower()
        check_destination_type(destination_type)
        self.destination_type = destination_type
        self.destination_uri = destination_uri
        self.destination_connection_id = destination_connection_id
        self.storage_conn_id = storage_conn_id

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
                    "storage_conn_id": self.storage_conn_id,
                },
                templated=frozenset({"source_uri", "destination_uri"}),
                requires=frozenset(
                    {Capability.NATIVE_OPERATOR}
                    if airflow_only(self.destination_type)
                    else ()
                ),
            )
        ]
