"""A new environment file from a few answers: what ``debussy init`` writes.

The questions come with defaults derived from the earlier answers (the
buckets from one base location, the datasets from the TRACER layer names), so
pressing Enter all the way gives a file that loads. ``build_environment`` turns
the answers into the environment's dict, and ``render_environment`` into the
YAML text, which ``ConfigEnvironment`` loads as any other environment file.
"""

from collections.abc import Callable
from dataclasses import dataclass

import yaml

#: Provider types ``debussy init`` knows, and the warehouse each defaults to.
#: ``none`` writes local paths and DuckDB: a run with no cloud.
PROVIDER_WAREHOUSES = {"gcp": "bigquery", "none": "duckdb"}
#: The local base folder of a run with no cloud.
LOCAL_BASE = ".debussy/local/storage"

Answers = dict[str, str]


@dataclass(frozen=True)
class Question:
    """One question: ``key`` in the answers, the text shown, a default that
    may depend on earlier answers, the allowed answers, and when it applies."""

    key: str
    text: str
    default: Callable[[Answers], str]
    choices: tuple[str, ...] = ()
    when: Callable[[Answers], bool] = lambda answers: True


def _is_gcp(answers: Answers) -> bool:
    return answers["provider"] == "gcp"


def _under_base(name: str) -> Callable[[Answers], str]:
    return lambda answers: f"{answers['base'].rstrip('/')}/{name}"


def _spark(answers: Answers) -> bool:
    return answers.get("spark") == "yes"


QUESTIONS = (
    Question(
        "provider",
        "Provider (none: a run with no cloud)",
        lambda answers: "gcp",
        tuple(PROVIDER_WAREHOUSES),
    ),
    Question(
        "project", "GCP project id", lambda answers: "my-gcp-project", when=_is_gcp
    ),
    Question("region", "Region", lambda answers: "us-central1", when=_is_gcp),
    Question("zone", "Zone", lambda answers: f"{answers['region']}-a", when=_is_gcp),
    Question(
        "connection_id",
        "Connection id (an Airflow connection, or DEBUSSY__GCP__<ID> locally)",
        lambda answers: "google_cloud_debussy",
        when=_is_gcp,
    ),
    Question(
        "warehouse",
        "Warehouse",
        lambda answers: PROVIDER_WAREHOUSES[answers["provider"]],
        ("bigquery", "duckdb"),
    ),
    Question(
        "base",
        "Base location of the buckets (each layer gets a folder under it)",
        lambda answers: (
            f"gs://{answers['project']}-debussy" if _is_gcp(answers) else LOCAL_BASE
        ),
    ),
    Question(
        "landing_bucket", "Transient layer: landing bucket", _under_base("landing")
    ),
    Question(
        "raw_vault_bucket", "Raw layer: raw vault bucket", _under_base("raw_vault")
    ),
    Question("raw_dataset", "Raw layer: raw dataset", lambda answers: "debussy_raw"),
    Question(
        "trusted_dataset",
        "Clean layer: trusted dataset",
        lambda answers: "debussy_trusted",
    ),
    Question(
        "refined_dataset",
        "Enhanced layer: refined dataset",
        lambda answers: "debussy_refined",
    ),
    Question(
        "reverse_etl_dataset",
        "Reverse ETL layer: reverse ETL dataset",
        lambda answers: "debussy_reverse_etl",
    ),
    Question(
        "temp_dataset",
        "Reverse ETL layer: temp dataset",
        lambda answers: "debussy_temp",
    ),
    Question(
        "reverse_etl_bucket",
        "Reverse ETL layer: reverse ETL bucket",
        _under_base("reverse_etl"),
    ),
    Question(
        "spark",
        "Do pipelines use the Spark engine (Dataproc)?",
        lambda answers: "no",
        ("yes", "no"),
        when=_is_gcp,
    ),
    Question(
        "staging_bucket", "Spark: staging bucket", _under_base("staging"), when=_spark
    ),
    Question(
        "artifact_bucket",
        "Spark: artifact bucket",
        _under_base("artifacts"),
        when=_spark,
    ),
)


def ask_all(
    ask: Callable[[Question, str], str], given: Answers | None = None
) -> Answers:
    """Answer every question that applies, in order. ``given`` answers are
    used as they are; ``ask(question, default)`` answers the others (return
    the default to accept it)."""
    answers: Answers = {}
    given = given or {}
    for question in QUESTIONS:
        if not question.when(answers):
            continue
        default = question.default(answers)
        answer = given.get(question.key) or ask(question, default) or default
        if question.choices and answer not in question.choices:
            raise ValueError(
                f"{question.key}: {answer!r} is not one of "
                f"{', '.join(question.choices)}"
            )
        answers[question.key] = answer
    return answers


def build_environment(answers: Answers) -> dict:
    """The environment's dict, in the layout ``ConfigEnvironment`` loads."""
    environment: dict = {}
    if _is_gcp(answers):
        environment["providers"] = {
            "main": {
                "type": "gcp",
                "connection_id": answers["connection_id"],
                "project": answers["project"],
                "region": answers["region"],
                "zone": answers["zone"],
            }
        }
        environment["warehouse"] = {"type": answers["warehouse"], "provider": "main"}
    else:
        environment["warehouse"] = {"type": answers["warehouse"]}
    environment["layers"] = {
        "transient": {"landing_bucket": answers["landing_bucket"]},
        "raw": {
            "raw_vault_bucket": answers["raw_vault_bucket"],
            "raw_dataset": answers["raw_dataset"],
        },
        "clean": {"trusted_dataset": answers["trusted_dataset"]},
        "enhanced": {"refined_dataset": answers["refined_dataset"]},
        "reverse_etl": {
            "reverse_etl_dataset": answers["reverse_etl_dataset"],
            "temp_dataset": answers["temp_dataset"],
            "reverse_etl_bucket": answers["reverse_etl_bucket"],
        },
    }
    if _spark(answers):
        environment["engines"] = {
            "spark": {
                "provider": "main",
                "staging_bucket": answers["staging_bucket"],
                "artifact_bucket": answers["artifact_bucket"],
            }
        }
    return environment


HEADER = """\
# Debussy environment, written by `debussy init`.
# Where each layer of data lives (the TRACER model: Transient, Raw, Clean,
# Enhanced, Reverse ETL), on which warehouse, with which provider.
# Pipelines read these values as DEBUSSY__<KEY> variables (DEBUSSY__PROJECT,
# DEBUSSY__RAW_VAULT_BUCKET...), so the examples need no other change.
"""


def render_environment(environment: dict) -> str:
    """The environment as YAML, with a short header."""
    return HEADER + yaml.safe_dump(environment, sort_keys=False)
