"""Amazon S3 on Airflow.

The hooks of Debussy's own operators for ``s3://`` URIs, with the Amazon provider
(``debussy[airflow-aws]``), and the boto3 session of an Airflow connection for the
provider's functions (``debussy.provider.cloud.aws``).
"""

#: The package with the Amazon provider's hooks.
PROVIDER_PACKAGE = "apache-airflow-providers-amazon"

#: Airflow provider package -> the Debussy extra that installs it.
AIRFLOW_EXTRAS = {PROVIDER_PACKAGE: "airflow-aws"}


def bucket_and_key(uri: str) -> tuple[str, str]:
    """The bucket and key of ``s3://<bucket>/<key>``."""
    if not uri.startswith("s3://"):
        raise ValueError(f"Expected a s3:// URI, got {uri!r}")
    bucket, _, key = uri[len("s3://") :].partition("/")
    if not bucket or not key:
        raise ValueError(f"{uri!r} must name a bucket and an object")
    return bucket, key


def _hook(conn_id):
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(aws_conn_id=conn_id or "aws_default")


def s3_read(uri: str, conn_id: str | None) -> bytes:
    """The bytes of ``s3://<bucket>/<key>``."""
    bucket, key = bucket_and_key(uri)
    body = _hook(conn_id).get_key(key, bucket_name=bucket).get()["Body"]
    return body.read()


def s3_list(pattern: str, conn_id: str | None) -> list[str]:
    """The URIs of the objects matching ``s3://<bucket>/<glob>``, sorted.

    ``*`` does not cross ``/``.
    """
    from debussy.routing.storage import glob_regex

    bucket, glob = bucket_and_key(pattern)
    matcher = glob_regex(glob)
    keys = _hook(conn_id).list_keys(bucket_name=bucket, prefix=glob.split("*")[0])
    return sorted(f"s3://{bucket}/{key}" for key in keys if matcher.fullmatch(key))


def _prefix(uri: str) -> tuple[str, str]:
    bucket, _, prefix = uri[len("s3://") :].strip("/").partition("/")
    return bucket, prefix


def s3_replace_directory(
    uri: str, file_name: str, data: bytes, conn_id: str | None
) -> str:
    """Delete the objects under ``s3://<bucket>/<prefix>/`` and write ``data``.

    The data is written as ``<prefix>/<file_name>``. Returns the new object's URI.
    """
    bucket, prefix = _prefix(uri)
    hook = _hook(conn_id)
    if prefix:
        keys = hook.list_keys(bucket_name=bucket, prefix=f"{prefix}/")
        if keys:
            hook.delete_objects(bucket, keys)
    key = f"{prefix}/{file_name}" if prefix else file_name
    hook.load_bytes(data, key=key, bucket_name=bucket, replace=True)
    return f"s3://{bucket}/{key}"


def s3_delete_directory(uri: str, conn_id: str | None) -> None:
    """Delete the objects under ``s3://<bucket>/<prefix>/``."""
    bucket, prefix = _prefix(uri)
    if not prefix:
        raise ValueError(f"{uri} names a whole bucket: refusing to empty it")
    hook = _hook(conn_id)
    keys = hook.list_keys(bucket_name=bucket, prefix=f"{prefix}/")
    if keys:
        hook.delete_objects(bucket, keys)


def session(conn_id: str):
    """The boto3 session of the Airflow connection ``conn_id`` and its endpoint URL.

    It uses the Amazon provider's ``AwsBaseHook``, else the connection's login, password
    and ``region_name``/``endpoint_url`` extras (or boto3's default chain when it has
    none).
    """
    try:
        from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
    except ImportError:
        return _session_without_provider(conn_id)
    hook = AwsBaseHook(aws_conn_id=conn_id, client_type="s3")
    return hook.get_session(), hook.conn_config.endpoint_url


def _session_without_provider(conn_id: str):
    import boto3
    from airflow.sdk import BaseHook

    conn = BaseHook.get_connection(conn_id)
    extra = conn.extra_dejson or {}
    kwargs = {"region_name": extra.get("region_name")}
    if conn.login:
        kwargs["aws_access_key_id"] = conn.login
        kwargs["aws_secret_access_key"] = conn.password
        kwargs["aws_session_token"] = extra.get("aws_session_token")
    session_kwargs = {k: v for k, v in kwargs.items() if v}
    return boto3.Session(**session_kwargs), extra.get("endpoint_url")


def s3_download(uri: str, local_path: str, conn_id: str | None) -> None:
    """Download ``s3://<bucket>/<key>`` to ``local_path``."""
    bucket, key = bucket_and_key(uri)
    _hook(conn_id).get_conn().download_file(bucket, key, local_path)


def s3_upload(local_path: str, uri: str, conn_id: str | None) -> None:
    """Upload ``local_path`` to ``s3://<bucket>/<key>``, replacing it."""
    bucket, key = bucket_and_key(uri)
    _hook(conn_id).load_file(
        filename=local_path, key=key, bucket_name=bucket, replace=True
    )


#: Storage type -> its operations with the provider's hook (see
#: ``debussy.orchestrator.airflow.storages``).
STORAGES = {
    "s3": {
        "schemes": ("s3",),
        "download": s3_download,
        "upload": s3_upload,
        "read": s3_read,
        "list": s3_list,
        "replace_directory": s3_replace_directory,
        "delete_directory": s3_delete_directory,
        "provider": PROVIDER_PACKAGE,
    },
}

#: Connection kind -> the function that reads it
#: (``debussy.orchestrator.airflow.connections``).
CONNECTIONS = {"aws": session}
