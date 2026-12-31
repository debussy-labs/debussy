"""Rewrites of Airflow 2 template names and Debussy 1.x variables in a pipeline file.

Template names change only inside Jinja expressions (``{{ ... }}``, also the doubled
``{{{{ ... }}}}`` of reverse ETL queries), so a column called ``execution_date`` stays
as it is.
"""

import re
from pathlib import Path

#: A Jinja expression, single or doubled braces.
JINJA = re.compile(r"\{\{.*?\}\}", re.DOTALL)
#: ``macros.ds_format(execution_date, '<in>', '<out>')``.
DS_FORMAT = re.compile(
    r"macros\.ds_format\(\s*(?:execution_date|logical_date)\s*,\s*"
    r"(['\"])[^'\"]*\1\s*,\s*(['\"])([^'\"]*)\2\s*\)"
)
#: Airflow 2 names inside Jinja and their Airflow 3 / Debussy 2.0 names,
#: longest first.
RENAMED = (
    ("next_execution_date", "data_interval_end"),
    ("dag_run.start_date", "run_start"),
    ("execution_date", "logical_date"),
)
#: Airflow 2 names with no exact replacement: reported, not changed.
REMOVED = (
    "prev_execution_date",
    "prev_ds",
    "next_ds",
    "tomorrow_ds",
    "yesterday_ds",
    "prev_execution_date_success",
)
DAGS_FOLDER = re.compile(r"\$\{DEBUSSY_CONCERT__DAGS_FOLDER\}/?([^\s'\"}]*)")
CONCERT_VARIABLE = re.compile(r"\$\{DEBUSSY_CONCERT__([A-Z0-9_]+)\}")
BUCKET_URI = re.compile(r"gs://(\$\{DEBUSSY__[A-Z0-9_]*BUCKET\})")


def _word(name: str) -> re.Pattern:
    return re.compile(r"(?<![\w.])" + re.escape(name) + r"(?!\w)")


def rewrite_jinja(text: str) -> tuple[str, list[str]]:
    """Airflow 2 template names inside Jinja expressions."""
    changes: list[str] = []

    def expression(match: re.Match) -> str:
        source = match.group(0)
        result = DS_FORMAT.sub(
            lambda m: f"logical_date.strftime('{m.group(3)}')", source
        )
        if result != source:
            changes.append(
                "macros.ds_format(execution_date, ...) -> logical_date.strftime(...)"
            )
        for old, new in RENAMED:
            pattern = _word(old)
            if pattern.search(result):
                result = pattern.sub(new, result)
                changes.append(f"{old} -> {new} in templates")
        return result

    return JINJA.sub(expression, text), sorted(set(changes))


def removed_names(text: str) -> list[str]:
    """Airflow 2 names with no exact replacement, used in Jinja."""
    found = set()
    for match in JINJA.finditer(text):
        for name in REMOVED:
            if _word(name).search(match.group(0)):
                found.add(name)
    return sorted(found)


def rewrite_variables(
    text: str, yaml_path: Path, dags_folder: Path | None
) -> tuple[str, list[str]]:
    """Rewrite ``${DEBUSSY_CONCERT__...}`` variables, and drop ``gs://`` before bucket ones.

    Bucket variables are URIs in 2.0, so ``gs://`` in front of one is not needed.
    """
    changes: list[str] = []

    def dags_folder_path(match: re.Match) -> str:
        rest = match.group(1)
        if dags_folder is not None and rest:
            target = (dags_folder / rest).resolve()
            folder = yaml_path.parent.resolve()
            if target.is_relative_to(folder):
                changes.append(
                    "${DEBUSSY_CONCERT__DAGS_FOLDER} -> ${DEBUSSY__PIPELINE_FOLDER}"
                )
                relative = target.relative_to(folder).as_posix()
                return "${DEBUSSY__PIPELINE_FOLDER}/" + relative
        changes.append("${DEBUSSY_CONCERT__DAGS_FOLDER} -> ${DEBUSSY__DAGS_FOLDER}")
        return "${DEBUSSY__DAGS_FOLDER}" + (f"/{rest}" if rest else "")

    text = DAGS_FOLDER.sub(dags_folder_path, text)
    text, count = CONCERT_VARIABLE.subn(r"${DEBUSSY__\1}", text)
    if count:
        changes.append("${DEBUSSY_CONCERT__<NAME>} -> ${DEBUSSY__<NAME>}")
    text, count = BUCKET_URI.subn(r"\1", text)
    if count:
        changes.append("gs://${DEBUSSY__<X>_BUCKET} -> ${DEBUSSY__<X>_BUCKET} (a URI)")
    return text, sorted(set(changes))
