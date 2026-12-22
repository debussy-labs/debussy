"""The Azure part of a new environment file (``debussy init``).

It has the storage account, region and connection, and containers in ADLS Gen2
(``debussy.core.config.environment.scaffold``).
"""

from debussy.core.config.environment.scaffold import Answers, Question

#: The warehouse the scaffold proposes: BigQuery reads only Cloud Storage.
WAREHOUSE = "actian"

#: The engines this platform runs (Spark with the local runner, for now).
ENGINES = ("spark",)

QUESTIONS = (
    Question(
        "account",
        "Storage account (ADLS Gen2, hierarchical namespace on)",
        lambda answers: "mycompanydebussy",
    ),
    Question("region", "Region", lambda answers: "eastus"),
    Question(
        "connection_id",
        "Connection id (an Airflow connection, or DEBUSSY__AZURE__<ID> locally)",
        lambda answers: "azure_debussy",
    ),
    Question(
        "container",
        "Container of the platform (the layers get folders in it)",
        lambda answers: "debussy",
    ),
)


def base(answers: Answers) -> str:
    """The default base location of the buckets: the answered container."""
    return answers["container"]


def provider(answers: Answers) -> dict:
    """The ``platform`` section."""
    return {
        "type": "azure",
        "connection_id": answers["connection_id"],
        "account": answers["account"],
        "region": answers["region"],
    }
