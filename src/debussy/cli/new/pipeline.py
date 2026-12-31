"""``debussy new pipeline``: what every pipeline type shares."""

import argparse
import datetime as dt
import os
import re
import shlex
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from typing import TextIO

from debussy.application.environment import environment_file_given
from debussy.application.schema.definition import yaml_scalar
from debussy.cli.errors import EXIT_OK, CliError
from debussy.cli.new.project import PIPELINES_FOLDER
from debussy.cli.questions import Questions
from debussy.connections import is_secret_uri, variable_name
from debussy.core.config.environment import ConfigEnvironment
from debussy.core.local import nearest_environment_file

#: Pipeline type -> the module that writes it: ``write(request)`` returns its files.
PIPELINE_TYPES = {
    "rdbms_ingestion": "debussy.cli.new.ingestion",
    "sql_transformation": "debussy.cli.new.sql_transformation",
    "data_vault": "debussy.cli.new.data_vault",
    "dimensional_model": "debussy.cli.new.dimensional_model",
    "reverse_etl_warehouse_to_rdbms": "debussy.cli.new.reverse_etl",
    "reverse_etl_warehouse_to_storage": "debussy.cli.new.reverse_etl",
    "synthetic_to_rdbms": "debussy.cli.new.synthetic",
}
#: The types that are written from another pipeline of the project.
_FROM_PIPELINE = ("sql_transformation", "data_vault", "dimensional_model")
#: The types this command writes in a later release.
LATER_TYPES = ("dbt_transformation", "warehouse_ingestion")
PIPELINE_FILE = "composition.yaml"

_ID = re.compile(r"[A-Za-z][\w.-]*", re.ASCII)
_PRESET = re.compile(r"@(once|hourly|daily|weekly|monthly|quarterly|yearly|continuous)")
_CRON_FIELDS = 5


@dataclass(frozen=True)
class Request:
    """What the command was asked for, and how to ask for the rest."""

    args: argparse.Namespace
    type: str
    questions: Questions
    environment: ConfigEnvironment
    environment_file: Path
    out: TextIO

    @property
    def pipelines(self) -> Path:
        """The folder of the project's pipelines."""
        return self.environment_file.parent / PIPELINES_FOLDER

    @property
    def name(self) -> str:
        """The pipeline's ``name``: its id, as a part of a table's name."""
        return identifier(self.args.id)

    @property
    def warehouse(self) -> str | None:
        warehouse = self.environment.warehouse
        return warehouse.type if warehouse else None

    @property
    def schedule(self) -> str | None:
        schedule = self.args.schedule
        return None if schedule.lower() in ("none", "null", "") else schedule

    @property
    def start_date(self) -> dt.date:
        return self.args.start_date or dt.datetime.now(dt.UTC).date()

    def header(self, tags: tuple[str, ...], description: str) -> list[str]:
        """The ``pipeline`` section."""
        start = self.start_date
        schedule = yaml_quoted(self.schedule) if self.schedule else "null"
        return [
            "pipeline:",
            f"  id: {yaml_scalar(self.args.id)}",
            f"  description: {yaml_scalar(description)}",
            f"  schedule: {schedule}",
            "  max_active_runs: 1",
            "  start_date: "
            f"{{year: {start.year}, month: {start.month}, day: {start.day}}}",
            "  tags:",
            *(f"    - {yaml_scalar(tag)}" for tag in ("framework:debussy", *tags)),
        ]


def identifier(text: str) -> str:
    """``text`` as a part of a table's or a variable's name."""
    return re.sub(r"\W", "_", text)


def yaml_quoted(text: str) -> str:
    """``text`` as a double-quoted YAML scalar."""
    escaped = text.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def yaml_block(key: str, text: str, indent: int) -> list[str]:
    """``key`` with a text of several lines, kept as it is."""
    space = " " * indent
    lines = [line.rstrip() for line in text.strip("\n").splitlines()]
    # The indentation of the block is said when its first line has one of its own.
    mark = "|2-" if lines and lines[0].startswith(" ") else "|-"
    return [f"{space}{key}: {mark}", *(f"{space}  {line}".rstrip() for line in lines)]


def check_options(kind: str, options: dict, allowed: tuple[str, ...]) -> None:
    """Refuse the options of a movement that are for another pipeline type."""
    for option in options:
        if option not in ("name", *allowed):
            raise CliError(f"--{option.replace('_', '-')} is not for {kind}")


def one_option(name: str, options: dict, choices: tuple[str, ...]) -> str | None:
    """The one of ``choices`` that the movement ``name`` gives, if any."""
    given = [option for option in choices if options.get(option)]
    if len(given) > 1:
        shown = ", ".join(f"--{option.replace('_', '-')}" for option in given)
        raise CliError(f"{name}: give only one of {shown}")
    return given[0] if given else None


def read_query_file(path: str) -> str:
    return Path(path).expanduser().read_text(encoding="utf-8-sig")


def clean_query(name: str, text: str) -> str:
    """The query without the semicolon at its end."""
    text = text.strip().rstrip(";").rstrip()
    if not text:
        raise CliError(f"{name}: the query is empty")
    return text


def connection_help(connection: str, example: str) -> str | None:
    """How to set the variable of ``connection``, when it is one that is not set."""
    if is_secret_uri(connection):
        return None
    variable = variable_name(connection)
    if variable in os.environ:
        return None
    return f"export {variable}='{example}'"


def check_schedule(schedule: str | None) -> None:
    if schedule is None or _PRESET.fullmatch(schedule):
        return
    if schedule.startswith("@") or len(schedule.split()) != _CRON_FIELDS:
        raise CliError(
            f"--schedule {schedule!r} is not a cron expression with {_CRON_FIELDS} "
            "fields, a preset such as @daily, or none"
        )


def _pipeline_type(args, questions: Questions) -> str:
    kinds = tuple(PIPELINE_TYPES)
    kind = args.type or questions.choose("Pipeline type", kinds[0], kinds)
    if kind in LATER_TYPES:
        raise CliError(f"debussy new pipeline --type {kind} comes in Debussy 2.1")
    if kind not in PIPELINE_TYPES:
        raise CliError(f"--type {kind!r} is not one of {', '.join(kinds)}")
    return kind


def _project_environment() -> Path:
    found = environment_file_given(None) or nearest_environment_file(Path.cwd())
    if found is None:
        raise CliError(
            "Not in a project: no environment.yaml in this folder or its parents. "
            "debussy new project creates one"
        )
    return found.resolve()


def _relative(path: Path) -> Path:
    cwd = Path.cwd().resolve()
    return path.relative_to(cwd) if path.is_relative_to(cwd) else path


def cmd_new_pipeline(args, out, ask_input=input) -> int:
    if not _ID.fullmatch(args.id):
        raise CliError(
            f"{args.id!r} is not a pipeline id: use letters, digits, _, - and ., with "
            "a letter first"
        )
    environment_file = _project_environment()
    folder = environment_file.parent / PIPELINES_FOLDER / args.id
    if folder.exists() and not args.force:
        raise CliError(f"{_relative(folder)} exists: pass --force to overwrite it")
    questions = Questions(ask_input, args.no_input)
    kind = _pipeline_type(args, questions)
    if args.from_pipeline and kind not in _FROM_PIPELINE:
        raise CliError(f"--from-pipeline is not for {kind}")
    if args.from_vault and kind != "dimensional_model":
        raise CliError(f"--from-vault is not for {kind}")
    environment = ConfigEnvironment.load_from_file(environment_file)
    request = Request(args, kind, questions, environment, environment_file, out)
    check_schedule(request.schedule)
    # Everything is asked and read before the first file is written.
    files = import_module(PIPELINE_TYPES[kind]).write(request)
    for name, text in files.items():
        file = folder / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text, encoding="utf-8")
        print(f"wrote    {_relative(file)}", file=out)
    pipeline = shlex.quote(str(_relative(folder / PIPELINE_FILE)))
    start = request.start_date
    print(
        f"\nNext:\n  debussy validate {pipeline}\n"
        f"  debussy run {pipeline} --logical-date {start} "
        f"--data-interval-end {start + dt.timedelta(days=1)}",
        file=out,
    )
    return EXIT_OK
