"""Cloud Storage: replace the files under a prefix."""

import logging

from debussy.provider.gcp.credentials import connection_credentials

log = logging.getLogger(__name__)


def replace_prefix(
    uri: str, file_name: str, data: bytes, gcp_conn_id: str | None = None
) -> str:
    """Delete the objects under ``gs://<bucket>/<prefix>/`` and write ``data``
    as ``<prefix>/<file_name>``. Returns the new object's URI."""
    from google.cloud import storage

    bucket_name, _, prefix = uri[len("gs://") :].strip("/").partition("/")
    creds, project = connection_credentials(gcp_conn_id)
    client = storage.Client(project=project, credentials=creds)
    bucket = client.bucket(bucket_name)
    for blob in client.list_blobs(bucket, prefix=f"{prefix}/" if prefix else None):
        blob.delete()
    name = f"{prefix}/{file_name}" if prefix else file_name
    bucket.blob(name).upload_from_string(data, content_type="application/octet-stream")
    return f"gs://{bucket_name}/{name}"
