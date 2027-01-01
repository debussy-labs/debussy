"""The scaffold of a new environment file.

It is what ``debussy init`` and ``debussy new project`` write.

Each provider and engine package contributes its part of the file (the
``platform``, the default location of the buckets, its ``engines``
section) with default values; the questions only let the user change them,
and ``--no-input`` takes them all.

The questions come with defaults derived from the earlier answers (the
buckets from one base location, the datasets from the TRACER layer names), so
pressing Enter all the way gives a file that loads. ``build_environment`` turns
the answers into the environment's dict, and ``render_environment`` into the
YAML text, which ``ConfigEnvironment`` loads as any other environment file.

Each platform declares its part in ``SCAFFOLD`` (platform type -> module), so
this module names none. The module has:

* ``QUESTIONS``: what to ask about the platform (project, region...), asked
  only when that platform is chosen.
* ``WAREHOUSE``: the warehouse proposed with it.
* ``ENGINES``: the engines it runs, such as ``("spark",)``.
* ``base(answers)``: the default base location of the buckets, without a
  scheme (``<bucket>/<path>``), or a local path.
* ``provider(answers)``: the ``platform`` section, or ``None`` for no cloud.

A warehouse that is a service of its own (``WAREHOUSE_CONNECTIONS``) gets a
question for its ``connection_id``.

Each engine with an ``engines`` section declares its part the same way, in
``SCAFFOLD`` of its package (engine name -> module, ``debussy.engine``), with:

* ``QUESTIONS``: what to ask about the engine, after the layers.
* ``section(answers, platform)``: its ``engines.<name>`` entry, or ``None``
  when it is not used. ``platform`` is the platform section, or ``None``.
"""

from collections.abc import Callable
from dataclasses import dataclass, replace
from importlib import import_module
from types import ModuleType

import yaml

Answers = dict[str, str]


@dataclass(frozen=True)
class Question:
    """One question to ask, with its ``key`` in the answers.

    It has the text shown, a default that may depend on earlier answers, the allowed
    answers, and when it applies.
    """

    key: str
    text: str
    default: Callable[[Answers], str]
    choices: tuple[str, ...] = ()
    when: Callable[[Answers], bool] = lambda answers: True
    #: Allowed answers that depend on earlier answers (instead of ``choices``).
    choices_from: Callable[[Answers], tuple[str, ...]] | None = None


def provider_scaffolds() -> dict[str, ModuleType]:
    """Provider type -> its scaffold module.

    The first is the default: the one of ``debussy.registry.providers.default()``.
    """
    from debussy.registry.providers import declared, default

    scaffolds = {**default().SCAFFOLD, **declared("SCAFFOLD")}
    return {kind: import_module(module) for kind, module in scaffolds.items()}


def engine_scaffolds() -> dict[str, ModuleType]:
    """Engine name -> its scaffold module (``SCAFFOLD`` of the engine packages)."""
    from debussy.registry.engines import declared

    return {
        name: import_module(module) for name, module in declared("SCAFFOLD").items()
    }


def _warehouses(answers: Answers) -> tuple[str, ...]:
    """The warehouses that read the chosen platform's storage."""
    from debussy.core.config.environment import (
        NO_PROVIDER,
        storage_schemes,
        warehouse_load_schemes,
    )
    from debussy.registry.providers import declared

    loads = warehouse_load_schemes()
    if answers["platform"] == NO_PROVIDER:
        return tuple(
            sorted(name for name in declared("WAREHOUSES") if name not in loads)
        )
    scheme = storage_schemes().get(answers["platform"])
    return tuple(
        sorted(
            name
            for name in declared("WAREHOUSES")
            if scheme in loads.get(name, (scheme,))
        )
    )


def _warehouse_connections() -> dict[str, str]:
    from debussy.registry.providers import declared

    return declared("WAREHOUSE_CONNECTIONS")


def chosen_provider(answers: Answers) -> ModuleType:
    """The scaffold module of the provider the answers chose."""
    return provider_scaffolds()[answers["platform"]]


def _is(kind: str) -> Callable[[Answers], bool]:
    return lambda answers: answers["platform"] == kind


def under_base(name: str) -> Callable[[Answers], str]:
    """A default: the folder ``name`` under the answered base location."""
    return lambda answers: f"{answers['base'].rstrip('/')}/{name}"


LAYER_QUESTIONS = (
    Question(
        "landing_bucket", "Transient layer: landing bucket", under_base("landing")
    ),
    Question(
        "raw_vault_bucket", "Raw layer: raw vault bucket", under_base("raw_vault")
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
        under_base("reverse_etl"),
    ),
)


def questions() -> tuple[Question, ...]:
    """Every question, in order.

    The name, the provider and its own questions, the warehouse, the base location, the layers,
    then the engines'.
    """
    scaffolds = provider_scaffolds()
    kinds = tuple(scaffolds)
    provider_questions = tuple(
        replace(question, when=_is(kind))
        for kind, scaffold in scaffolds.items()
        for question in scaffold.QUESTIONS
    )
    return (
        Question(
            "name",
            "Name of the environment, such as dev or production",
            lambda answers: "dev",
        ),
        Question(
            "platform",
            "Platform: the cloud of the data platform (none: no cloud)",
            lambda answers: kinds[0],
            kinds,
        ),
        *provider_questions,
        Question(
            "warehouse",
            "Warehouse",
            lambda answers: chosen_provider(answers).WAREHOUSE,
            choices_from=_warehouses,
        ),
        Question(
            "warehouse_connection_id",
            "Warehouse connection id (an Airflow connection, or "
            "DEBUSSY__CONNECTION__<ID> locally)",
            lambda answers: _warehouse_connections()[answers["warehouse"]],
            when=lambda answers: answers["warehouse"] in _warehouse_connections(),
        ),
        Question(
            "base",
            "Base location of the buckets (each layer gets a folder under it)",
            lambda answers: chosen_provider(answers).base(answers),
        ),
        *LAYER_QUESTIONS,
        *(
            question
            for scaffold in engine_scaffolds().values()
            for question in scaffold.QUESTIONS
        ),
    )


def ask_all(
    ask: Callable[[Question, str], str], given: Answers | None = None
) -> Answers:
    """Answer every question that applies, in order.

    ``given`` answers are used as they are; ``ask(question, default)`` answers the others (return the default to accept it).
    """
    answers: Answers = {}
    given = given or {}
    for question in questions():
        if not question.when(answers):
            continue
        default = question.default(answers)
        if question.choices_from is not None:
            question = replace(question, choices=question.choices_from(answers))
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
    environment: dict = {"name": answers["name"]}
    provider = chosen_provider(answers).provider(answers)
    if provider is not None:
        environment["platform"] = provider
    environment["warehouse"] = {"type": answers["warehouse"]}
    if answers.get("warehouse_connection_id"):
        environment["warehouse"]["connection_id"] = answers["warehouse_connection_id"]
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
    engines = {
        name: section
        for name, scaffold in engine_scaffolds().items()
        if (section := scaffold.section(answers, provider)) is not None
    }
    if engines:
        environment["engines"] = engines
    return environment


HEADER = """\
# Debussy environment, written by `debussy init` or `debussy new project`.
# Where each layer of data lives (the TRACER model: Transient, Raw, Clean,
# Enhanced, Reverse ETL), on which warehouse, on which cloud. Buckets have no
# scheme: the platform's cloud gives it.
# Pipelines read these values as DEBUSSY__<KEY> variables (DEBUSSY__PROJECT,
# DEBUSSY__RAW_VAULT_BUCKET...), so the examples need no other change.
"""


def render_environment(environment: dict) -> str:
    """The environment as YAML, with a short header."""
    return HEADER + yaml.safe_dump(environment, sort_keys=False)
