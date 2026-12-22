"""The AWS part of a new environment file (``debussy init``).

It has the region and connection, and buckets in S3
(``debussy.core.config.environment.scaffold``).
"""

from debussy.core.config.environment.scaffold import Answers, Question

#: The warehouse the scaffold proposes: BigQuery reads only Cloud Storage.
WAREHOUSE = "actian"

#: The engines this platform runs (Spark with the local runner, for now).
ENGINES = ("spark",)

QUESTIONS = (
    Question("region", "Region", lambda answers: "us-east-1"),
    Question(
        "connection_id",
        "Connection id (an Airflow connection, or DEBUSSY__AWS__<ID> locally)",
        lambda answers: "aws_debussy",
    ),
    Question(
        "bucket",
        "S3 bucket of the platform (the layers get folders in it)",
        lambda answers: "my-company-debussy",
    ),
)


def base(answers: Answers) -> str:
    """The default base location of the buckets: the answered bucket."""
    return answers["bucket"]


def provider(answers: Answers) -> dict:
    """The ``platform`` section."""
    return {
        "type": "aws",
        "connection_id": answers["connection_id"],
        "region": answers["region"],
    }
