"""Amazon S3 on Airflow: the hooks of Debussy's own operators for ``s3://``
URIs, with the Amazon provider (``debussy[airflow-aws]``). The only module of
``debussy.provider.cloud.aws`` that imports Airflow; see
``debussy.provider.cloud.gcp.airflow`` for why the Airflow side of a cloud is a
module of its own."""

#: The package with the Amazon provider's hooks.
PROVIDER_PACKAGE = "apache-airflow-providers-amazon"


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

    return S3Hook(aws_conn_id=conn_id)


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
#: ``debussy.orchestrator.airflow.operators.storages``).
STORAGES = {
    "s3": {
        "schemes": ("s3",),
        "download": s3_download,
        "upload": s3_upload,
        "provider": PROVIDER_PACKAGE,
    },
}
