"""``StorageToStorageOperator``: a copy between any two storages.

The storages are Cloud Storage, S3, Azure Blob Storage, Azure Data Lake Storage Gen2,
SFTP and a local path, for the pairs without a provider transfer operator.

The storage hooks come from the Airflow side of each provider
(``debussy.orchestrator.airflow.storages``), so this module holds
no cloud-specific code.
"""

import os
import tempfile
from urllib.parse import urlsplit

from airflow.sdk import BaseOperator

from debussy.orchestrator.airflow import storages


class StorageToStorageOperator(BaseOperator):
    """Copy a file between two storages with the providers' hooks.

    It downloads the file with the source's hook to a temporary folder, then uploads it
    with the destination's.

    ``source_type`` and ``destination_type`` are ``gcs`` (``gs://<bucket>/<name>``,
    ``GCSHook``), ``s3`` (``s3://<bucket>/<key>``, ``S3Hook``), ``azure_blob``
    (``wasbs://<container>@<account>.blob.core.windows.net/<path>``,
    ``WasbHook``), ``adls`` (``abfss://<file system>@<account>.dfs.core.windows.net/<path>``,
    ``AzureDataLakeStorageV2Hook``), ``sftp`` (a remote path, ``SFTPHook``) or
    ``local`` (a path on the worker). Each needs its Airflow provider. The
    connection ids are the hooks' (``storage_conn_id``, ``aws_conn_id``...). The
    hooks come from the Airflow side of each provider
    (``debussy.orchestrator.airflow.integrations``, collected by
    ``debussy.orchestrator.airflow.storages``).

    With ``keep_file_name``, ``destination_uri`` is a folder and the file
    keeps the source's name. Returns the destination.
    """

    template_fields = ("source_uri", "destination_uri")

    def __init__(
        self,
        *,
        source_uri: str,
        destination_uri: str,
        destination_type: str,
        source_type: str = "gcs",
        source_conn_id: str | None = None,
        destination_conn_id: str | None = None,
        keep_file_name: bool = False,
        **kwargs,
    ):
        super().__init__(**kwargs)
        storages.operation(source_type, "download")
        storages.operation(destination_type, "upload")
        self.source_uri = source_uri
        self.destination_uri = destination_uri
        self.source_type = source_type
        self.destination_type = destination_type
        self.source_conn_id = source_conn_id
        self.destination_conn_id = destination_conn_id
        self.keep_file_name = keep_file_name

    def execute(self, context):
        download = storages.operation(self.source_type, "download")
        upload = storages.operation(self.destination_type, "upload")
        file_name = os.path.basename(urlsplit(self.source_uri).path.rstrip("/"))
        destination = self.destination_uri
        if self.keep_file_name:
            destination = f"{destination.rstrip('/')}/{file_name}"
        with tempfile.TemporaryDirectory() as folder:
            local_path = os.path.join(folder, file_name or "file")
            self.log.info("Downloading %s", self.source_uri)
            download(self.source_uri, local_path, self.source_conn_id)
            self.log.info("Uploading %s", destination)
            upload(local_path, destination, self.destination_conn_id)
        return destination
