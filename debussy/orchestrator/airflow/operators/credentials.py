"""``StageCredentialsOperator`` and ``DeleteCredentialsOperator``: a
connection written for a job that runs elsewhere, and its removal
(``debussy.provider.connections.staged``).
"""

from airflow.sdk import BaseOperator

from debussy.orchestrator.airflow.operators import connections, storages


class StageCredentialsOperator(BaseOperator):
    """Write a connection under ``folder_uri`` for a job that runs elsewhere,
    such as a Spark job (``debussy.provider.connections.staged``). Returns the
    file's URI, which the job gets instead of the secret.

    ``connection`` is an Airflow connection id (Airflow's secrets backends
    apply) or a secret URI (``env:``, ``file:``, a Secret Manager secret, read
    with the credentials of ``gcp_conn_id``). ``storage_conn_id`` writes the
    file, with the hook of ``folder_uri``'s storage."""

    template_fields = ("folder_uri",)

    def __init__(
        self,
        connection: str,
        folder_uri: str,
        database: str | None = None,
        gcp_conn_id: str | None = None,
        storage_conn_id: str | None = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.connection = connection
        self.folder_uri = folder_uri
        self.database = database
        self.gcp_conn_id = gcp_conn_id
        self.storage_conn_id = storage_conn_id

    def execute(self, context):
        from debussy.provider.connections import is_secret_uri
        from debussy.provider.connections.secrets import read_secret
        from debussy.provider.connections.staged import credentials_file

        if is_secret_uri(self.connection):
            settings = read_secret(self.connection, conn_id=self.gcp_conn_id)
        else:
            settings = connections.connection_settings(self.connection)
        name, data = credentials_file(settings, self.database)
        uri = storages.replace_directory(
            self.folder_uri, name, data, self.storage_conn_id, log_=self.log
        )
        self.log.info("Staged the credentials of the job under %s", self.folder_uri)
        return uri


class DeleteCredentialsOperator(BaseOperator):
    """Delete the credentials ``StageCredentialsOperator`` wrote under
    ``folder_uri``."""

    template_fields = ("folder_uri",)

    def __init__(self, folder_uri: str, storage_conn_id: str | None = None, **kwargs):
        super().__init__(**kwargs)
        self.folder_uri = folder_uri
        self.storage_conn_id = storage_conn_id

    def execute(self, context):
        storages.delete_directory(self.folder_uri, self.storage_conn_id, log_=self.log)
        self.log.info("Deleted the staged credentials under %s", self.folder_uri)
