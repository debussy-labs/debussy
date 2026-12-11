"""Cloud Storage for Spark jobs that run outside Dataproc (the ``local``
runner, ``debussy.provider.cloud.nocloud.spark``).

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
import urllib.request
from pathlib import Path

from debussy.core.local import local_home
from debussy.provider.cloud.gcp.credentials import gcp_settings

log = logging.getLogger(__name__)

#: The Cloud Storage connector release: Hadoop 3.3+ (PySpark 3.5 and 4), Java 11+.
CONNECTOR_VERSION = "3.1.24"
CONNECTOR_URL = (
    "https://repo1.maven.org/maven2/com/google/cloud/bigdataoss/gcs-connector/"
    f"{CONNECTOR_VERSION}/gcs-connector-{CONNECTOR_VERSION}-shaded.jar"
)
CONNECTOR_JAR_VARIABLE = "DEBUSSY__GCP__SPARK_CONNECTOR_JAR"


def connector_jar() -> str:
    """The path of the connector's JAR, downloaded on first use."""
    own = os.environ.get(CONNECTOR_JAR_VARIABLE)
    if own:
        return os.path.expanduser(own)
    path = local_home() / "cache" / "jars" / Path(CONNECTOR_URL).name
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        log.info("Downloading the Cloud Storage connector for Spark: %s", CONNECTOR_URL)
        partial = path.with_suffix(".part")
        urllib.request.urlretrieve(CONNECTOR_URL, partial)
        partial.replace(path)
    return str(path)


def hadoop_properties(connection_id: str | None) -> dict[str, str]:
    """The Spark properties that register the connector, with the
    credentials and project of ``connection_id``."""
    settings = gcp_settings(connection_id)
    properties = {
        "spark.hadoop.fs.gs.impl": "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem",
        "spark.hadoop.fs.AbstractFileSystem.gs.impl": (
            "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS"
        ),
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


def local_config(connection_id: str | None) -> dict:
    """What a local Spark job needs for ``gs://``: ``jar_file_uris`` and
    ``properties``."""
    return {
        "jar_file_uris": [connector_jar()],
        "properties": hadoop_properties(connection_id),
    }
