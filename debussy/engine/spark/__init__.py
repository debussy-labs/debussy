"""The Spark engine: jobs that a Spark runner runs.

A Spark runner (``debussy.core.contracts.actions.spark``) runs them, on Dataproc,
locally with ``spark-submit``, or any runner a provider registers.

A job is a file, not an installed package: each module here that is a job
imports only ``pyspark`` and the standard library, and ``ARTIFACTS`` lists
them so ``debussy env create`` uploads them where the runners read them
(``{artifact_bucket}/debussy/<version>/spark/``).
"""

from pathlib import Path

#: The ``engines.spark`` section (``debussy.engine`` explains the keys). The
#: runners are the ones the providers declare in ``SPARK_RUNNERS``
#: (``debussy.routing.spark``).
ENVIRONMENT = {
    "spark": {
        "required": ("staging_bucket",),
        "runners": "SPARK_RUNNERS",
        "default_runners": "SPARK_DEFAULT_RUNNERS",
        "job_files": "debussy.engine.spark",
        "flat_keys": ("staging_bucket", "artifact_bucket"),
    }
}

#: Its part of a new environment file, the engines.spark section (``debussy init``).
SCAFFOLD = {"spark": "debussy.engine.spark.scaffold"}

#: The job files, relative to this package.
ARTIFACTS = ("rdbms_to_storage.py", "storage_to_rdbms.py")

#: Where the job files are uploaded, under the environment's artifact bucket.
ARTIFACT_FOLDER = "debussy/{version}/spark"


def packaged_file(name: str) -> str:
    """The path of a job file in the installed package."""
    return str(Path(__file__).resolve().parent / name)


def artifact_uri(artifact_bucket: str, name: str) -> str:
    """The URI of a job file once uploaded to ``artifact_bucket``."""
    from debussy import __version__

    folder = ARTIFACT_FOLDER.format(version=__version__)
    return f"{artifact_bucket.rstrip('/')}/{folder}/{name}"


def hadoop_version() -> str:
    """The Hadoop version of the installed PySpark.

    It is the one of its ``hadoop-client-api-<version>.jar``, for the Hadoop connectors
    a local job adds (``hadoop-aws``, ``hadoop-azure``), which must match it.
    """
    import re

    import pyspark

    jars = Path(pyspark.__file__).resolve().parent / "jars"
    for jar in jars.glob("hadoop-client-api-*.jar"):
        match = re.fullmatch(r"hadoop-client-api-(.+)\.jar", jar.name)
        if match:
            return match.group(1)
    raise RuntimeError(f"No hadoop-client-api JAR in {jars}: cannot match Hadoop")
