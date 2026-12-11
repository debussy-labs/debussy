"""The Google Cloud part of a new environment file (``debussy init``): the
project, region and connection, and buckets in Cloud Storage
(``debussy.core.config.environment.scaffold``)."""

from debussy.core.config.environment.scaffold import Answers, Question

#: The warehouse the scaffold proposes.
WAREHOUSE = "bigquery"

#: The engines this provider runs (Spark on Dataproc).
ENGINES = ("spark",)

QUESTIONS = (
    Question("project", "GCP project id", lambda answers: "my-gcp-project"),
    Question("region", "Region", lambda answers: "us-central1"),
    Question("zone", "Zone", lambda answers: f"{answers['region']}-a"),
    Question(
        "connection_id",
        "Connection id (an Airflow connection, or DEBUSSY__GCP__<ID> locally)",
        lambda answers: "google_cloud_debussy",
    ),
)


def base(answers: Answers) -> str:
    """The default base location of the buckets: one per project."""
    return f"gs://{answers['project']}-debussy"


def provider(answers: Answers) -> dict:
    """The provider's entry in ``providers``."""
    return {
        "type": "gcp",
        "connection_id": answers["connection_id"],
        "project": answers["project"],
        "region": answers["region"],
        "zone": answers["zone"],
    }
