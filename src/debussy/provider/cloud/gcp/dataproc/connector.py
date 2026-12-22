"""Cloud Storage for Spark jobs that run outside Dataproc.

It is for the ``local`` runner (``debussy.provider.cloud.nocloud.spark``).

Dataproc ships the Cloud Storage connector; the PySpark of ``pip`` does not,
so a job on a laptop cannot read or write ``gs://`` without it. When a local
job names ``gs://`` URIs and no storage root stands in for the buckets, the
local runner adds ``local_config(connection_id)``: the connector's shaded JAR
(downloaded once from Maven Central into the local home's ``cache/jars``) and
the Hadoop properties that register it, with the credentials of the
connection id:

* ``DEBUSSY__GCP__<CONN_ID>``'s ``key_path``: a service account key file;
* otherwise Application Default Credentials
  (``gcloud auth application-default login`` or
  ``GOOGLE_APPLICATION_CREDENTIALS``).

The project is the one of ``DEBUSSY__GCP__<CONN_ID>`` or
``GOOGLE_CLOUD_PROJECT``, when set. ``spark_config.properties`` win over
these properties, and ``DEBUSSY__GCP__SPARK_CONNECTOR_JAR`` names a JAR of
your own instead of the download.
"""

import logging
import os

from debussy.connections.jars import cached_jar
from debussy.provider.cloud.gcp.credentials import gcp_settings

log = logging.getLogger(__name__)

#: The Cloud Storage connector release: Hadoop 3.3+ (PySpark 3.5 and 4), Java 11+.
CONNECTOR_VERSION = "3.1.24"
CONNECTOR_URL = (
    "https://repo1.maven.org/maven2/com/google/cloud/bigdataoss/gcs-connector/"
    f"{CONNECTOR_VERSION}/gcs-connector-{CONNECTOR_VERSION}-shaded.jar"
)
#: The SHA-256 of that file: the download is deleted if it differs.
CONNECTOR_SHA256 = "5620c3792efe43f43590c8da4dff8b892e91eaab69dee0a06c6ebcfdf70e4ae3"
CONNECTOR_JAR_VARIABLE = "DEBUSSY__GCP__SPARK_CONNECTOR_JAR"


def connector_jar() -> str:
    """The path of the connector's JAR, downloaded on first use."""
    own = os.environ.get(CONNECTOR_JAR_VARIABLE)
    if own:
        return os.path.expanduser(own)
    return cached_jar(
        CONNECTOR_URL, CONNECTOR_SHA256, "the Cloud Storage connector for Spark"
    )


def hadoop_properties(connection_id: str | None) -> dict[str, str]:
    """The Spark properties that register the connector.

    They have the credentials and project of ``connection_id``.
    """
    settings = gcp_settings(connection_id)
    properties = {
        "spark.hadoop.fs.gs.impl": "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem",
        "spark.hadoop.fs.AbstractFileSystem.gs.impl": (
            "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS"
        ),
        # Parquet's vectored reads call the connector's vectored API, which was built
        # against a newer Hadoop than the one of some PySpark releases and fails with
        # NoSuchMethodError. Normal reads work with every pairing.
        "spark.hadoop.parquet.hadoop.vectored.io.enabled": "false",
    }
    if settings.key_path:
        properties["spark.hadoop.fs.gs.auth.type"] = "SERVICE_ACCOUNT_JSON_KEYFILE"
        properties["spark.hadoop.fs.gs.auth.service.account.json.keyfile"] = (
            os.path.expanduser(settings.key_path)
        )
    else:
        properties["spark.hadoop.fs.gs.auth.type"] = "APPLICATION_DEFAULT"
    if settings.project:
        properties["spark.hadoop.fs.gs.project.id"] = settings.project
    return properties


def local_config(connection_id: str | None, hosts: tuple[str, ...] = ()) -> dict:
    """What a local Spark job needs for ``gs://``.

    It is ``jar_file_uris`` and ``properties``. ``hosts``, the job's buckets, are not
    needed.
    """
    return {
        "jar_file_uris": [connector_jar()],
        "properties": hadoop_properties(connection_id),
    }
