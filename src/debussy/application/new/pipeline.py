"""A new pipeline: what every pipeline type shares."""

import datetime as dt
import re
from dataclasses import dataclass, field
from importlib import import_module
from pathlib import Path

from debussy.application.environment import environment_file_given
from debussy.application.errors import (
    ApplicationError,
    FileInTheWay,
    ProjectNotFound,
    RequestError,
)
from debussy.application.new.dialog import Dialog
from debussy.application.new.project import PIPELINES_FOLDER
from debussy.application.project import shown_path
from debussy.application.schema.definition import yaml_scalar
from debussy.core.config.environment import ConfigEnvironment
from debussy.core.local import nearest_environment_file

#: Pipeline type -> the module that writes it: ``write(request)`` returns its files.
PIPELINE_TYPES = {
    "rdbms_ingestion": "debussy.application.new.ingestion",
    "bigquery_ingestion": "debussy.application.new.bigquery_ingestion",
    "sql_transformation": "debussy.application.new.sql_transformation",
    "dbt_transformation": "debussy.application.new.dbt_transformation",
    "data_vault": "debussy.application.new.data_vault",
    "dimensional_model": "debussy.application.new.dimensional_model",
    "reverse_etl_warehouse_to_rdbms": "debussy.application.new.reverse_etl",
    "reverse_etl_warehouse_to_storage": "debussy.application.new.reverse_etl",
    "synthetic_to_rdbms": "debussy.application.new.synthetic",
}
#: The types that are written from another pipeline of the project.
_FROM_PIPELINE = ("sql_transformation", "data_vault", "dimensional_model")
#: The types that are for a later release.
LATER_TYPES = ("warehouse_ingestion",)
PIPELINE_FILE = "composition.yaml"

_ID = re.compile(r"[A-Za-z][\w.-]*", re.ASCII)
_PRESET = re.compile(r"@(once|hourly|daily|weekly|monthly|quarterly|yearly|continuous)")
_CRON_FIELDS = 5


@dataclass(frozen=True)
class NewPipeline:
    """What the user gives about a new pipeline. The rest is asked."""

    #: Its id, and the name of its folder.
    id: str
    type: str | None = None
    #: A cron expression, a preset such as ``@hourly``, or ``none``.
    schedule: str = "@daily"
    #: Today, without one.
    start_date: dt.date | None = None
    #: Whether to write over a pipeline that exists.
    overwrite: bool = False
    #: The source of an ingestion, its tables, and their schema.
    source: str | None = None
    tables: tuple[str, ...] = ()
    schema: str | None = None
    #: The ingestions, or the data vault, that it reads: an id or a YAML file.
    from_pipeline: tuple[str, ...] = ()
    from_vault: str | None = None
    #: The options of each movement, with its ``name``, and the ones of all.
    movements: tuple[dict, ...] = ()
    movement_defaults: dict = field(default_factory=dict)


@dataclass(frozen=True)
class CreatedPipeline:
    """The files of a new pipeline."""

    files: list[Path]
    #: The YAML file, which is one of them.
    pipeline: Path
    start_date: dt.date


@dataclass(frozen=True)
class Request:
    """What a pipeline is written from, and how to ask for the rest."""

    given: NewPipeline
    type: str
    dialog: Dialog
    environment: ConfigEnvironment
    environment_file: Path

    @property
    def pipelines(self) -> Path:
        """The folder of the project's pipelines."""
        return self.environment_file.parent / PIPELINES_FOLDER

    @property
    def name(self) -> str:
        """The pipeline's ``name``: its id, as a part of a table's name."""
        return identifier(self.given.id)

    @property
    def warehouse(self) -> str | None:
        warehouse = self.environment.warehouse
        return warehouse.type if warehouse else None

    @property
    def schedule(self) -> str | None:
        schedule = self.given.schedule
        return None if schedule.lower() in ("none", "null", "") else schedule

    @property
    def start_date(self) -> dt.date:
        return self.given.start_date or dt.datetime.now(dt.UTC).date()

    def header(self, tags: tuple[str, ...], description: str) -> list[str]:
        """The ``pipeline`` section."""
        start = self.start_date
        schedule = yaml_quoted(self.schedule) if self.schedule else "null"
        return [
            "pipeline:",
            f"  id: {yaml_scalar(self.given.id)}",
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
            raise RequestError(f"{{{option}}} is not for {kind}", option)


def one_option(name: str, options: dict, choices: tuple[str, ...]) -> str | None:
    """The one of ``choices`` that the movement ``name`` gives, if any."""
    given = [option for option in choices if options.get(option)]
    if len(given) > 1:
        shown = ", ".join(f"{{{option}}}" for option in given)
        raise RequestError(f"{name}: give only one of {shown}", *given)
    return given[0] if given else None


def read_query_file(path: str) -> str:
    return Path(path).expanduser().read_text(encoding="utf-8-sig")


def ask_movements(request: "Request") -> list[dict]:
    """The movements, asked one by one until an empty name."""
    if request.dialog.no_input:
        raise RequestError("Name the movements with {movements} NAME", "movements")
    names = [request.dialog.require("Movement name", "movements")]
    while name := request.dialog.answer("Another movement (Enter: no more)", ""):
        names.append(name)
    return [{"name": name} for name in names]


#: The options of a movement that say what it reads.
QUERY_OPTIONS = ("query", "query_file", "table")


def query_or_table(
    request: "Request", name: str, options: dict, text: str
) -> tuple[str | None, str | None]:
    """The query of the movement ``name``, or the table that it reads whole.

    ``text`` is the question, for a movement that gives neither. An answer of one word is
    a table.
    """
    given = one_option(name, options, QUERY_OPTIONS)
    if given == "table":
        return None, options["table"]
    if given == "query_file":
        return clean_query(name, read_query_file(options["query_file"])), None
    query = options.get("query") or request.dialog.require(text, *QUERY_OPTIONS)
    if len(query.split()) == 1:
        return None, query
    return clean_query(name, query), None


def check_names(names: list[str]) -> None:
    """Refuse two movements with one name."""
    lower = [name.lower() for name in names]
    repeated = sorted({name for name in lower if lower.count(name) > 1})
    if repeated:
        raise ApplicationError(f"More than one movement is named {', '.join(repeated)}")


def clean_query(name: str, text: str) -> str:
    """The query without the semicolon at its end."""
    text = text.strip().rstrip(";").rstrip()
    if not text:
        raise ApplicationError(f"{name}: the query is empty")
    return text


def check_schedule(schedule: str | None) -> None:
    if schedule is None or _PRESET.fullmatch(schedule):
        return
    if schedule.startswith("@") or len(schedule.split()) != _CRON_FIELDS:
        raise RequestError(
            f"{{schedule}} {schedule!r} is not a cron expression with {_CRON_FIELDS} "
            "fields, a preset such as @daily, or none",
            "schedule",
        )


def _pipeline_type(given: str | None, dialog: Dialog) -> str:
    kinds = tuple(PIPELINE_TYPES)
    kind = given or dialog.choose("Pipeline type", kinds[0], kinds)
    if kind in LATER_TYPES:
        raise ApplicationError(f"A new {kind} comes in a later release of Debussy")
    if kind not in PIPELINE_TYPES:
        raise RequestError(
            f"{{type}} {kind!r} is not one of {', '.join(kinds)}", "type"
        )
    return kind


def _project_environment() -> Path:
    found = environment_file_given(None) or nearest_environment_file(Path.cwd())
    if found is None:
        raise ProjectNotFound(
            "Not in a project: no environment.yaml in this folder or its parents"
        )
    return found.resolve()


def create_pipeline(given: NewPipeline, dialog: Dialog) -> CreatedPipeline:
    """Write a pipeline in the project that the current directory is in."""
    if not _ID.fullmatch(given.id):
        raise ApplicationError(
            f"{given.id!r} is not a pipeline id: use letters, digits, _, - and ., with "
            "a letter first"
        )
    environment_file = _project_environment()
    folder = environment_file.parent / PIPELINES_FOLDER / given.id
    if folder.exists() and not given.overwrite:
        raise FileInTheWay(f"{shown_path(folder)} exists")
    kind = _pipeline_type(given.type, dialog)
    if given.from_pipeline and kind not in _FROM_PIPELINE:
        raise RequestError(f"{{from_pipeline}} is not for {kind}", "from_pipeline")
    if given.from_vault and kind != "dimensional_model":
        raise RequestError(f"{{from_vault}} is not for {kind}", "from_vault")
    environment = ConfigEnvironment.load_from_file(environment_file)
    request = Request(given, kind, dialog, environment, environment_file)
    check_schedule(request.schedule)
    # Everything is asked and read before the first file is written.
    texts = import_module(PIPELINE_TYPES[kind]).write(request)
    files = {folder / name: text for name, text in texts.items()}
    for file, text in files.items():
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text, encoding="utf-8")
    return CreatedPipeline(list(files), folder / PIPELINE_FILE, request.start_date)
