"""Cloud Storage: read a file, and replace the files under a prefix."""

import logging

from debussy.provider.gcp.credentials import connection_credentials

log = logging.getLogger(__name__)


def _client(gcp_conn_id: str | None):
    from google.cloud import storage

    creds, project = connection_credentials(gcp_conn_id)
    return storage.Client(project=project, credentials=creds)


def _split(uri: str) -> tuple[str, str]:
    """The bucket and object name of ``gs://<bucket>/<name>``."""
    bucket_name, _, name = uri[len("gs://") :].partition("/")
    return bucket_name, name


def download(uri: str, gcp_conn_id: str | None = None) -> bytes:
    """The bytes of the object ``gs://<bucket>/<name>``."""
    bucket_name, name = _split(uri)
    if not name:
        raise ValueError(f"{uri} names a bucket, not an object")
    log.info("Downloading %s", uri)
    return _client(gcp_conn_id).bucket(bucket_name).blob(name).download_as_bytes()


def replace_prefix(
    uri: str, file_name: str, data: bytes, gcp_conn_id: str | None = None
) -> str:
    """Delete the objects under ``gs://<bucket>/<prefix>/`` and write ``data``
    as ``<prefix>/<file_name>``. Returns the new object's URI."""
    bucket_name, _, prefix = uri[len("gs://") :].strip("/").partition("/")
    client = _client(gcp_conn_id)
    bucket = client.bucket(bucket_name)
    for blob in client.list_blobs(bucket, prefix=f"{prefix}/" if prefix else None):
        blob.delete()
    name = f"{prefix}/{file_name}" if prefix else file_name
    bucket.blob(name).upload_from_string(data, content_type="application/octet-stream")
    return f"gs://{bucket_name}/{name}"
