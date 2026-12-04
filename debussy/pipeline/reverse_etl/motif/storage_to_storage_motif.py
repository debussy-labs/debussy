from debussy.core.motif.motif_base import MotifBase
from debussy.core.tasks import TaskSpec

#: Destination types of ``storage.to_storage``.
DESTINATION_TYPES = ("gcs", "sftp", "local")


class StorageToStorageMotif(MotifBase):
    """Copy the exported file to its destination: the ``storage.to_storage``
    action, with plain params.

    * ``gcs``: ``destination_uri`` is the object ``gs://<bucket>/<name>``. The
      copy runs with the credentials of ``destination_connection_id``, which
      must also read the exported file.
    * ``sftp``: ``destination_uri`` is the remote folder; the file keeps its
      name. ``destination_connection_id`` is the SFTP connection, and
      ``gcp_conn_id`` reads the exported file.
    * ``local``: ``destination_uri`` is a file path on the machine that runs
      the task; ``gcp_conn_id`` reads the exported file.

    On Airflow each type is a Google provider operator; locally it is
    ``debussy.provider.storage.copy_file``.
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
                action="storage.to_storage",
                params={
                    "source_uri": self.source_uri,
                    "destination_uri": self.destination_uri,
                    "destination_type": self.destination_type,
                    "destination_connection_id": self.destination_connection_id,
                    "gcp_conn_id": self.gcp_conn_id,
                },
                templated={"source_uri", "destination_uri"},
            )
        ]
