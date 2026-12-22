"""Amazon S3: read, write, list and copy files.

It also replaces the files under a prefix, and has the buckets of ``debussy env``
(``debussy.routing``).
"""

import logging

from debussy.provider.cloud.aws.credentials import client
from debussy.routing.storage import glob_regex

log = logging.getLogger(__name__)

#: Keys per ``DeleteObjects`` request, S3's limit.
DELETE_BATCH = 1000


def _split(uri: str) -> tuple[str, str]:
    """The bucket and key of ``s3://<bucket>/<key>``."""
    if not uri.startswith("s3://"):
        raise ValueError(f"Expected a s3:// URI, got {uri!r}")
    bucket, _, key = uri[len("s3://") :].partition("/")
    return bucket, key


def _object(uri: str) -> tuple[str, str]:
    bucket, key = _split(uri)
    if not key:
        raise ValueError(f"{uri} names a bucket, not an object")
    return bucket, key


def _keys(s3, bucket: str, prefix: str):
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", ()):
            yield item["Key"]


def _delete(s3, bucket: str, keys: list[str]) -> None:
    for start in range(0, len(keys), DELETE_BATCH):
        batch = [{"Key": key} for key in keys[start : start + DELETE_BATCH]]
        s3.delete_objects(Bucket=bucket, Delete={"Objects": batch, "Quiet": True})


def download(uri: str, conn_id: str | None = None) -> bytes:
    """The bytes of the object ``s3://<bucket>/<key>``."""
    bucket, key = _object(uri)
    log.info("Downloading %s", uri)
    return client(conn_id).get_object(Bucket=bucket, Key=key)["Body"].read()


def download_to_file(uri: str, local_path: str, conn_id: str | None = None) -> None:
    """Download the object ``s3://<bucket>/<key>`` to ``local_path``.

    It does so without holding it in memory.
    """
    bucket, key = _object(uri)
    log.info("Downloading %s", uri)
    client(conn_id).download_file(bucket, key, local_path)


def list_objects(pattern: str, conn_id: str | None = None) -> list[str]:
    """The URIs of the objects matching ``s3://<bucket>/<glob>``, sorted."""
    bucket, glob = _split(pattern)
    if not glob:
        raise ValueError(f"{pattern} names a bucket, not objects")
    matcher = glob_regex(glob)
    prefix = glob.split("*", 1)[0]
    keys = _keys(client(conn_id), bucket, prefix)
    return sorted(f"s3://{bucket}/{key}" for key in keys if matcher.fullmatch(key))


def replace_prefix(
    uri: str, file_name: str, data: bytes, conn_id: str | None = None
) -> str:
    """Delete the objects under ``s3://<bucket>/<prefix>/`` and write ``data``.

    The data is written as ``<prefix>/<file_name>``. Returns the new object's URI.
    """
    bucket, prefix = _split(uri.strip().rstrip("/"))
    s3 = client(conn_id)
    if prefix:
        _delete(s3, bucket, list(_keys(s3, bucket, f"{prefix}/")))
    key = f"{prefix}/{file_name}" if prefix else file_name
    s3.put_object(Bucket=bucket, Key=key, Body=data)
    return f"s3://{bucket}/{key}"


def delete_prefix(uri: str, conn_id: str | None = None) -> None:
    """Delete the objects under ``s3://<bucket>/<prefix>/``."""
    bucket, prefix = _split(uri.strip().rstrip("/"))
    if not prefix:
        raise ValueError(f"{uri} names a whole bucket: refusing to empty it")
    s3 = client(conn_id)
    _delete(s3, bucket, list(_keys(s3, bucket, f"{prefix}/")))


def upload(uri: str, data: bytes, conn_id: str | None = None) -> str:
    """Write ``data`` to the object ``s3://<bucket>/<key>``."""
    bucket, key = _object(uri)
    log.info("Uploading %s", uri)
    client(conn_id).put_object(Bucket=bucket, Key=key, Body=data)
    return uri


def copy(source_uri: str, destination_uri: str, conn_id: str | None = None) -> str:
    """Copy an object within S3, without downloading it."""
    source_bucket, source_key = _object(source_uri)
    destination_bucket, destination_key = _object(destination_uri)
    log.info("Copying %s to %s", source_uri, destination_uri)
    client(conn_id).copy(
        {"Bucket": source_bucket, "Key": source_key},
        destination_bucket,
        destination_key,
    )
    return destination_uri


def _not_found(error) -> bool:
    code = str(getattr(error, "response", {}).get("Error", {}).get("Code", ""))
    return code in ("404", "NoSuchBucket", "NoSuchKey", "NotFound")


def bucket_exists(bucket: str, connection_id: str | None = None) -> bool:
    """Whether the bucket exists (``debussy env check``)."""
    from botocore.exceptions import ClientError

    try:
        client(connection_id).head_bucket(Bucket=bucket)
    except ClientError as error:
        if _not_found(error):
            return False
        raise
    return True


def create_bucket(
    bucket: str,
    connection_id: str | None = None,
    location: str | None = None,
    project: str | None = None,
) -> str:
    """Create the bucket in the region ``location`` (else the connection's).

    It is for ``debussy env create``. Returns its URI. AWS has no project.
    """
    s3 = client(connection_id)
    region = location or s3.meta.region_name
    if region and region != "us-east-1":
        s3.create_bucket(
            Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": region}
        )
    else:
        s3.create_bucket(Bucket=bucket)
    log.info("Created bucket s3://%s", bucket)
    return f"s3://{bucket}"


def object_exists(uri: str, connection_id: str | None = None) -> bool:
    """Whether the object ``s3://<bucket>/<key>`` exists."""
    from botocore.exceptions import ClientError

    bucket, key = _split(uri)
    try:
        client(connection_id).head_object(Bucket=bucket, Key=key)
    except ClientError as error:
        if _not_found(error):
            return False
        raise
    return True


def _rules(s3, bucket: str) -> list[dict]:
    from botocore.exceptions import ClientError

    try:
        return s3.get_bucket_lifecycle_configuration(Bucket=bucket)["Rules"]
    except ClientError as error:
        code = error.response.get("Error", {}).get("Code")
        if code == "NoSuchLifecycleConfiguration":
            return []
        raise


def _is_expiry_rule(rule: dict, prefix: str) -> bool:
    return (
        rule.get("Filter", {}).get("Prefix") == prefix
        and "Days" in rule.get("Expiration", {})
        and rule.get("Status") == "Enabled"
    )


def expiry_days(
    bucket: str, prefix: str, suffix: str, connection_id: str | None = None
) -> int | None:
    """The days after which the bucket's lifecycle deletes the objects under ``prefix``.

    It is ``None`` without such a rule. S3 rules filter by prefix only, so ``suffix`` is
    not part of the rule.
    """
    for rule in _rules(client(connection_id), bucket):
        if _is_expiry_rule(rule, prefix):
            return rule["Expiration"]["Days"]
    return None


def set_expiry(
    bucket: str, prefix: str, suffix: str, days: int, connection_id: str | None = None
) -> None:
    """Make the bucket's lifecycle delete the objects under ``prefix`` after ``days``.

    ``suffix``: see ``expiry_days``. The bucket's other rules are kept; an earlier rule
    for the same prefix is replaced.
    """
    s3 = client(connection_id)
    rules = [rule for rule in _rules(s3, bucket) if not _is_expiry_rule(rule, prefix)]
    rules.append(
        {
            "ID": f"debussy-expire-{prefix}"[:255],
            "Filter": {"Prefix": prefix},
            "Status": "Enabled",
            "Expiration": {"Days": days},
        }
    )
    s3.put_bucket_lifecycle_configuration(
        Bucket=bucket, LifecycleConfiguration={"Rules": rules}
    )
    log.info("s3://%s deletes %s* after %s day(s)", bucket, prefix, days)


def copy_to(
    source_uri: str,
    destination_uri: str,
    destination_connection_id: str | None,
    storage_conn_id: str | None,
) -> str:
    """``storage.to_storage`` to S3.

    ``destination_uri`` is a ``s3://`` folder, and the file keeps its name (as Airflow's
    ``GCSToS3Operator`` writes it). It is written with the credentials of
    ``destination_connection_id``. From S3 the copy runs in S3; from any other storage
    the file is read with ``storage_conn_id`` (the source's connection) and uploaded.
    With a storage root set, both URIs are files under it.
    """
    from debussy.registry.providers import local
    from debussy.routing.storage import read_file, write_file

    if not destination_uri.startswith("s3://"):
        raise ValueError(f"A s3 destination is a s3:// folder, got {destination_uri!r}")
    file_name = source_uri.rstrip("/").rsplit("/", 1)[-1]
    destination_uri = f"{destination_uri.rstrip('/')}/{file_name}"
    source = local().local_uri(source_uri)
    destination = local().local_uri(destination_uri)
    if not destination.startswith("s3://"):
        return write_file(destination, read_file(source))
    if source.startswith("s3://"):
        return copy(source, destination, destination_connection_id)
    return upload(
        destination, read_file(source, storage_conn_id), destination_connection_id
    )
