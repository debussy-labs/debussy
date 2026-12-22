"""Cloud Storage: read, write, list and copy files.

It also replaces the files under a prefix.
"""

import logging

from debussy.provider.cloud.gcp.credentials import connection_credentials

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


def download_to_file(uri: str, local_path: str, gcp_conn_id: str | None = None) -> None:
    """Download the object ``gs://<bucket>/<name>`` to ``local_path``.

    It does so without holding it in memory.
    """
    bucket_name, name = _split(uri)
    if not name:
        raise ValueError(f"{uri} names a bucket, not an object")
    log.info("Downloading %s", uri)
    blob = _client(gcp_conn_id).bucket(bucket_name).blob(name)
    blob.download_to_filename(local_path)


def list_objects(pattern: str, gcp_conn_id: str | None = None) -> list[str]:
    """The URIs of the objects matching ``gs://<bucket>/<glob>``, sorted.

    The glob is Cloud Storage's ``match_glob``: ``*`` does not cross ``/``.
    """
    bucket_name, glob = _split(pattern)
    if not glob:
        raise ValueError(f"{pattern} names a bucket, not objects")
    client = _client(gcp_conn_id)
    blobs = client.list_blobs(client.bucket(bucket_name), match_glob=glob)
    return sorted(f"gs://{bucket_name}/{blob.name}" for blob in blobs)


def replace_prefix(
    uri: str, file_name: str, data: bytes, gcp_conn_id: str | None = None
) -> str:
    """Delete the objects under ``gs://<bucket>/<prefix>/`` and write ``data``.

    The data is written as ``<prefix>/<file_name>``. Returns the new object's URI.
    """
    bucket_name, _, prefix = uri[len("gs://") :].strip("/").partition("/")
    client = _client(gcp_conn_id)
    bucket = client.bucket(bucket_name)
    for blob in client.list_blobs(bucket, prefix=f"{prefix}/" if prefix else None):
        blob.delete()
    name = f"{prefix}/{file_name}" if prefix else file_name
    bucket.blob(name).upload_from_string(data, content_type="application/octet-stream")
    return f"gs://{bucket_name}/{name}"


def delete_prefix(uri: str, gcp_conn_id: str | None = None) -> None:
    """Delete the objects under ``gs://<bucket>/<prefix>/``."""
    bucket_name, _, prefix = uri[len("gs://") :].strip("/").partition("/")
    if not prefix:
        raise ValueError(f"{uri} names a whole bucket: refusing to empty it")
    client = _client(gcp_conn_id)
    for blob in client.list_blobs(client.bucket(bucket_name), prefix=f"{prefix}/"):
        blob.delete()


def upload(uri: str, data: bytes, gcp_conn_id: str | None = None) -> str:
    """Write ``data`` to the object ``gs://<bucket>/<name>``."""
    bucket_name, name = _split(uri)
    if not name:
        raise ValueError(f"{uri} names a bucket, not an object")
    log.info("Uploading %s", uri)
    blob = _client(gcp_conn_id).bucket(bucket_name).blob(name)
    blob.upload_from_string(data, content_type="application/octet-stream")
    return uri


def copy(source_uri: str, destination_uri: str, gcp_conn_id: str | None = None) -> str:
    """Copy an object within Cloud Storage, without downloading it."""
    source_bucket, source_name = _split(source_uri)
    destination_bucket, destination_name = _split(destination_uri)
    if not source_name or not destination_name:
        raise ValueError("Both URIs must name an object, not a bucket")
    log.info("Copying %s to %s", source_uri, destination_uri)
    client = _client(gcp_conn_id)
    bucket = client.bucket(source_bucket)
    bucket.copy_blob(
        bucket.blob(source_name), client.bucket(destination_bucket), destination_name
    )
    return destination_uri


def bucket_exists(bucket: str, connection_id: str | None = None) -> bool:
    """Whether the bucket exists (``debussy env check``)."""
    return _client(connection_id).lookup_bucket(bucket) is not None


def create_bucket(
    bucket: str,
    connection_id: str | None = None,
    location: str | None = None,
    project: str | None = None,
) -> str:
    """Create the bucket in ``project`` (else the connection's) and ``location``.

    It is for ``debussy env create``. Returns its URI.
    """
    _client(connection_id).create_bucket(bucket, project=project, location=location)
    log.info("Created bucket gs://%s", bucket)
    return f"gs://{bucket}"


def object_exists(uri: str, connection_id: str | None = None) -> bool:
    """Whether the object ``gs://<bucket>/<name>`` exists."""
    bucket_name, name = _split(uri)
    return _client(connection_id).bucket(bucket_name).blob(name).exists()


def _is_expiry_rule(rule: dict, prefix: str, suffix: str) -> bool:
    condition = rule.get("condition", {})
    return (
        rule.get("action", {}).get("type") == "Delete"
        and condition.get("matchesPrefix") == [prefix]
        and condition.get("matchesSuffix") == [suffix]
    )


def expiry_days(
    bucket: str, prefix: str, suffix: str, connection_id: str | None = None
) -> int | None:
    """The age in days after which the bucket's lifecycle deletes the objects.

    They are the objects named ``<prefix>...<suffix>``. It is ``None`` without such a
    rule.
    """
    found = _client(connection_id).get_bucket(bucket)
    for rule in found.lifecycle_rules:
        if _is_expiry_rule(dict(rule), prefix, suffix):
            return dict(rule).get("condition", {}).get("age")
    return None


def set_expiry(
    bucket: str, prefix: str, suffix: str, days: int, connection_id: str | None = None
) -> None:
    """Make the bucket's lifecycle delete the objects named ``<prefix>...<suffix>``.

    It deletes them after ``days`` days. The bucket's other rules are kept; an earlier
    rule for the same objects is replaced.
    """
    from google.cloud.storage.bucket import LifecycleRuleDelete

    found = _client(connection_id).get_bucket(bucket)
    rules = [
        rule
        for rule in found.lifecycle_rules
        if not _is_expiry_rule(dict(rule), prefix, suffix)
    ]
    rules.append(
        LifecycleRuleDelete(age=days, matches_prefix=[prefix], matches_suffix=[suffix])
    )
    found.lifecycle_rules = rules
    found.patch()
    log.info("gs://%s deletes %s*%s after %s day(s)", bucket, prefix, suffix, days)


def copy_to(
    source_uri: str,
    destination_uri: str,
    destination_connection_id: str | None,
    storage_conn_id: str | None,
) -> str:
    """``storage.to_storage`` to Cloud Storage.

    ``destination_uri`` is a ``gs://`` object, and the copy runs in Cloud Storage with
    the credentials of ``destination_connection_id``, as Airflow's ``GCSToGCSOperator``
    does. With a storage root set, both URIs are files under it.
    """
    from debussy.registry.providers import local
    from debussy.routing.storage import read_file, write_file

    if not destination_uri.startswith("gs://"):
        raise ValueError(f"A gcs destination is a gs:// URI, got {destination_uri!r}")
    source = local().local_uri(source_uri)
    destination = local().local_uri(destination_uri)
    if source.startswith("gs://") and destination.startswith("gs://"):
        return copy(source, destination, destination_connection_id)
    return write_file(
        destination, read_file(source, storage_conn_id), destination_connection_id
    )
