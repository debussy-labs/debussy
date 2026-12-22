"""Amazon S3 for Spark jobs that run outside AWS.

It is for the ``local`` runner (``debussy.provider.cloud.nocloud.spark``).

The PySpark of ``pip`` cannot read ``s3://`` without Hadoop's S3A connector.
When a local job names ``s3://`` URIs and no storage root stands in for the
buckets, the local runner adds ``local_config(connection_id)``:

* the package ``org.apache.hadoop:hadoop-aws`` of the Hadoop version PySpark
  ships (its AWS SDK comes with it), fetched by ``spark-submit --packages``
  from Maven Central or ``DEFAULT_ARTIFACT_REPOSITORY``;
* the properties that make ``s3://`` URIs use S3A;
* the credentials of the connection id (``debussy.provider.cloud.aws.credentials``)
  as ``AWS_*`` variables of the ``spark-submit`` process, which S3A's default
  chain reads, so they never appear on its command line. Without any,
  S3A's own chain (``~/.aws``, the instance role) applies.

``spark_config.properties`` win over these properties.
"""

from debussy.engine.spark import hadoop_version
from debussy.provider.cloud.aws.credentials import session


def local_config(connection_id: str | None, hosts: tuple[str, ...] = ()) -> dict:
    """What a local Spark job needs for ``s3://``.

    It is ``packages``, ``properties`` and ``environment``. ``hosts``, the job's
    buckets, are not needed.
    """
    found, endpoint_url = session(connection_id)
    properties = {
        "spark.hadoop.fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    }
    if found.region_name:
        properties["spark.hadoop.fs.s3a.endpoint.region"] = found.region_name
    if endpoint_url:
        properties["spark.hadoop.fs.s3a.endpoint"] = endpoint_url
        properties["spark.hadoop.fs.s3a.path.style.access"] = "true"
    environment = {}
    credentials = found.get_credentials()
    if credentials is not None:
        frozen = credentials.get_frozen_credentials()
        environment = {
            "AWS_ACCESS_KEY_ID": frozen.access_key,
            "AWS_SECRET_ACCESS_KEY": frozen.secret_key,
        }
        if frozen.token:
            environment["AWS_SESSION_TOKEN"] = frozen.token
    return {
        "packages": [f"org.apache.hadoop:hadoop-aws:{hadoop_version()}"],
        "properties": properties,
        "environment": environment,
    }
