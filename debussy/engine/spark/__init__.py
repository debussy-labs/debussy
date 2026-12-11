"""The Spark engine: jobs that a Spark runner runs (``debussy.core.contracts.actions.spark``),
on Dataproc, locally with ``spark-submit``, or any runner a provider
registers.

A job is a file, not an installed package: each module here that is a job
imports only ``pyspark`` and the standard library, and ``ARTIFACTS`` lists
them so ``debussy env create`` uploads them where the runners read them
(``{artifact_bucket}/debussy/<version>/spark/``).
"""

from pathlib import Path

#: The ``engines.spark`` section (``debussy.engine`` explains the keys). The
#: runners are the ones the providers declare in ``SPARK_RUNNERS``
#: (``debussy.provider.routing.spark``).
ENVIRONMENT = {
    "spark": {
        "required": ("staging_bucket",),
        "runners": "SPARK_RUNNERS",
        "default_runners": "SPARK_DEFAULT_RUNNERS",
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
