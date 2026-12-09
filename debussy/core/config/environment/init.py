"""A new environment file from a few answers: what ``debussy init`` writes.

The questions come with defaults derived from the earlier answers (the
buckets from one base location, the datasets from the TRACER layer names), so
pressing Enter all the way gives a file that loads. ``build_environment`` turns
the answers into the environment's dict, and ``render_environment`` into the
YAML text, which ``ConfigEnvironment`` loads as any other environment file.

Each provider declares its part in ``INIT`` (provider type -> module), so
this module names none. The module has:

* ``QUESTIONS``: what to ask about the provider (project, region...), asked
  only when that provider is chosen.
* ``WAREHOUSE``: the warehouse proposed with it.
* ``ENGINES``: the engines it runs, such as ``("spark",)``.
* ``base(answers)``: the default base location of the buckets.
* ``provider(answers)``: its entry in ``providers``, or ``None`` for none.
"""

from collections.abc import Callable
from dataclasses import dataclass, replace
from importlib import import_module
from types import ModuleType

import yaml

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


def provider_inits() -> dict[str, ModuleType]:
    """Provider type -> its init module, in the order of
    ``debussy.provider.PROVIDER_PACKAGES``: the first is the default."""
    from debussy.provider import declared

    return {kind: import_module(module) for kind, module in declared("INIT").items()}


def _warehouses() -> tuple[str, ...]:
    from debussy.provider import declared

    return tuple(sorted(declared("WAREHOUSES")))


def _chosen(answers: Answers) -> ModuleType:
    return provider_inits()[answers["provider"]]


def _is(kind: str) -> Callable[[Answers], bool]:
    return lambda answers: answers["provider"] == kind


def _under_base(name: str) -> Callable[[Answers], str]:
    return lambda answers: f"{answers['base'].rstrip('/')}/{name}"


def _runs_spark(answers: Answers) -> bool:
    return "spark" in _chosen(answers).ENGINES


def _spark(answers: Answers) -> bool:
    return answers.get("spark") == "yes"


def _runner_choices(answers: Answers) -> tuple[str, ...]:
    """The Spark runners the chosen provider can use: a runner that needs a
    provider only when there is one."""
    from debussy.core.config.environment.environment import spark_runners

    has_provider = _chosen(answers).provider(answers) is not None
    return tuple(
        sorted(
            name
            for name, declaration in spark_runners().items()
            if has_provider or not declaration.get("provider")
        )
    )


def _default_runner(answers: Answers) -> str:
    from debussy.core.config.environment.environment import spark_default_runners

    return spark_default_runners().get(answers["provider"], _runner_choices(answers)[0])


def _needs_job_files(answers: Answers) -> bool:
    """Whether the runner reads job files from the artifact bucket (a runner
    with ``packaged_files`` reads the installed package's)."""
    from debussy.core.config.environment.environment import spark_runners

    runner = spark_runners().get(answers.get("spark_runner", ""), {})
    return _spark(answers) and not runner.get("packaged_files")


LAYER_QUESTIONS = (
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
)

SPARK_QUESTIONS = (
    Question(
        "spark",
        "Do pipelines use the Spark engine?",
        lambda answers: "no",
        ("yes", "no"),
        when=_runs_spark,
    ),
    Question(
        "spark_runner",
        "Spark: runner (where the jobs run)",
        _default_runner,
        when=_spark,
    ),
    Question(
        "staging_bucket", "Spark: staging bucket", _under_base("staging"), when=_spark
    ),
    Question(
        "artifact_bucket",
        "Spark: artifact bucket (the job files)",
        _under_base("artifacts"),
        when=_needs_job_files,
    ),
)


def questions() -> tuple[Question, ...]:
    """Every question, in order: the provider and its own questions, the
    warehouse, the base location, the layers, then the engines."""
    inits = provider_inits()
    kinds = tuple(inits)
    provider_questions = tuple(
        replace(question, when=_is(kind))
        for kind, init in inits.items()
        for question in init.QUESTIONS
    )
    return (
        Question(
            "provider",
            "Provider (none: a run with no cloud)",
            lambda answers: kinds[0],
            kinds,
        ),
        *provider_questions,
        Question(
            "warehouse",
            "Warehouse",
            lambda answers: _chosen(answers).WAREHOUSE,
            _warehouses(),
        ),
        Question(
            "base",
            "Base location of the buckets (each layer gets a folder under it)",
            lambda answers: _chosen(answers).base(answers),
        ),
        *LAYER_QUESTIONS,
        *SPARK_QUESTIONS,
    )


def ask_all(
    ask: Callable[[Question, str], str], given: Answers | None = None
) -> Answers:
    """Answer every question that applies, in order. ``given`` answers are
    used as they are; ``ask(question, default)`` answers the others (return
    the default to accept it)."""
    answers: Answers = {}
    given = given or {}
    for question in questions():
        if not question.when(answers):
            continue
        default = question.default(answers)
        if question.key == "spark_runner":
            question = replace(question, choices=_runner_choices(answers))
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
    provider = _chosen(answers).provider(answers)
    if provider is not None:
        environment["providers"] = {"main": provider}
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
        spark = {"provider": "main"} if provider is not None else {}
        spark["runner"] = answers["spark_runner"]
        spark["staging_bucket"] = answers["staging_bucket"]
        if answers.get("artifact_bucket"):
            spark["artifact_bucket"] = answers["artifact_bucket"]
        environment["engines"] = {"spark": spark}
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
