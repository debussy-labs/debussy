"""The Spark engine's part of a new environment file (``debussy init``).

``debussy.core.config.environment.scaffold`` explains the interface.
"""

from debussy.core.config.environment import (
    engine_default_runners,
    engine_runners,
)
from debussy.core.config.environment.scaffold import (
    Answers,
    Question,
    chosen_provider,
    under_base,
)


def _offered(answers: Answers) -> bool:
    return "spark" in chosen_provider(answers).ENGINES


def _used(answers: Answers) -> bool:
    return answers.get("spark") == "yes"


def _runner_choices(answers: Answers) -> tuple[str, ...]:
    """The runners of the chosen platform, and the ones that need none."""
    return tuple(
        sorted(
            name
            for name, declaration in engine_runners("spark").items()
            if declaration.get("platform") in (None, answers["platform"])
        )
    )


def _default_runner(answers: Answers) -> str:
    return engine_default_runners("spark").get(
        answers["platform"], _runner_choices(answers)[0]
    )


def _needs_job_files(answers: Answers) -> bool:
    """Whether the runner reads job files from the artifact bucket.

    A runner with ``packaged_files`` reads the installed package's.
    """
    runner = engine_runners("spark").get(answers.get("spark_runner", ""), {})
    return _used(answers) and not runner.get("packaged_files")


QUESTIONS = (
    Question(
        "spark",
        "Do pipelines use the Spark engine?",
        lambda answers: "no",
        ("yes", "no"),
        when=_offered,
    ),
    Question(
        "spark_runner",
        "Spark: runner (where the jobs run)",
        _default_runner,
        when=_used,
        choices_from=_runner_choices,
    ),
    Question(
        "staging_bucket", "Spark: staging bucket", under_base("staging"), when=_used
    ),
    Question(
        "artifact_bucket",
        "Spark: artifact bucket (the job files)",
        under_base("artifacts"),
        when=_needs_job_files,
    ),
)


def section(answers: Answers, platform: dict | None) -> dict | None:
    """``engines.spark``: the runner and the buckets."""
    if not _used(answers):
        return None
    spark = {"runner": answers["spark_runner"]}
    spark["staging_bucket"] = answers["staging_bucket"]
    if answers.get("artifact_bucket"):
        spark["artifact_bucket"] = answers["artifact_bucket"]
    return spark
