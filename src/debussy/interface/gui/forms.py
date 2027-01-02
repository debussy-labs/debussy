"""What the app asks about each type of pipeline, without Qt.

A form gives a ``NewPipeline``. What it leaves out is asked by the use case, in the window,
with what the source or another pipeline says as the default.
"""

import datetime as dt
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import Enum, auto

from debussy.application.errors import ApplicationError
from debussy.application.new.pipeline import NewPipeline
from debussy.routing import rdbms, storage


class Kind(Enum):
    """How a field is filled."""

    TEXT = auto()
    #: Text of several lines.
    SQL = auto()
    WHOLE = auto()
    NUMBER = auto()
    CHOICE = auto()
    CONNECTION = auto()
    FOLDER = auto()
    #: One, or any number, of the pipelines of the project whose type is a choice.
    PIPELINE = auto()
    PIPELINES = auto()


@dataclass(frozen=True)
class Field:
    """A field of a form, by its name in ``NewPipeline`` or in a movement."""

    name: str
    label: str
    kind: Kind = Kind.TEXT
    hint: str = ""
    choices: tuple[str, ...] = ()
    required: bool = False
    #: What to write in it, for who does not know Debussy. It shows under the field.
    help: str = ""


@dataclass(frozen=True)
class Form:
    """The form of a type of pipeline."""

    type: str
    title: str
    #: What the pipeline does, for who chooses among the types.
    about: str
    group: str
    fields: tuple[Field, ...] = ()
    #: What every movement shares.
    shared: tuple[Field, ...] = ()
    #: What each movement has, and what the form calls one.
    movement: tuple[Field, ...] = ()
    movement_label: str = "Movement"
    #: At least one of these has a value: ``movements``, or names of ``fields``.
    any_of: tuple[str, ...] = ()


BRING, TRANSFORM, SEND, SAMPLE = (
    "Bring data in",
    "Transform it in the warehouse",
    "Send data out",
    "Create sample data",
)
_INGESTIONS = ("rdbms_ingestion", "bigquery_ingestion")
_NAME = Field("name", "Name", required=True, hint="letters, digits and _")
_QUERY = Field("query", "Query", Kind.SQL, hint="SELECT ...")
_FROM_INGESTIONS = Field(
    "from_pipeline",
    "Ingestions to read",
    Kind.PIPELINES,
    choices=_INGESTIONS,
    help="The pipelines that bring the tables. Their sources say the keys.",
)


def forms() -> tuple[Form, ...]:
    """The form of each type of pipeline."""
    databases = tuple(sorted(set(rdbms.destinations().values())))
    return (
        Form(
            "rdbms_ingestion",
            "From a database",
            "Copies tables of a database to the raw layer. Debussy reads the tables "
            "and the columns from the source, and then asks which ones to copy.",
            BRING,
            (
                Field(
                    "source",
                    "Source",
                    Kind.CONNECTION,
                    required=True,
                    help="The connection to the database. “Set...” creates one.",
                ),
                Field(
                    "schema",
                    "Schema",
                    hint="the default one of the source",
                    help="Where the tables are in the database. Most need none.",
                ),
            ),
        ),
        Form(
            "bigquery_ingestion",
            "From BigQuery",
            "Copies tables or queries of BigQuery to the raw layer, when the "
            "warehouse of the project is BigQuery.",
            BRING,
            shared=(
                Field("connection", "Connection id", hint="the one of the platform"),
            ),
            movement=(
                _NAME,
                Field("table", "Table", hint="project.dataset.table"),
                Field("query", "Or a query", Kind.SQL, hint="SELECT ..."),
                Field(
                    "columns",
                    "Columns",
                    hint="read from BigQuery when empty",
                    help="Such as: id integer, name varchar(100)",
                ),
            ),
            movement_label="Table",
            any_of=("movements",),
        ),
        Form(
            "sql_transformation",
            "With SQL",
            "Writes tables from your SQL, or a clean table from each raw table of an "
            "ingestion, with the last version of each row.",
            TRANSFORM,
            (
                Field(
                    "from_pipeline",
                    "Clean the tables of",
                    Kind.PIPELINE,
                    choices=_INGESTIONS,
                    help="Leave it empty to write only the tables of your SQL.",
                ),
            ),
            movement=(
                _NAME,
                Field("query", "Query", Kind.SQL, hint="SELECT ...", required=True),
                Field(
                    "destination",
                    "Table to write",
                    hint="the name, in the trusted dataset",
                ),
            ),
            movement_label="Table",
            any_of=("from_pipeline", "movements"),
        ),
        Form(
            "dbt_transformation",
            "With a dbt project",
            "Runs a dbt project that exists.",
            TRANSFORM,
            shared=(
                Field(
                    "dbt_project",
                    "dbt project",
                    Kind.FOLDER,
                    required=True,
                    help="The folder that has the dbt_project.yml.",
                ),
                Field(
                    "profiles_dir",
                    "Folder of profiles.yml",
                    Kind.FOLDER,
                    hint="the project's, or ~/.dbt",
                ),
                Field("target", "Target", hint="the default one of the profile"),
                Field(
                    "select",
                    "Models to run",
                    hint="all",
                    help="A selection of dbt, such as staging+ or tag:daily.",
                ),
            ),
        ),
        Form(
            "data_vault",
            "As a data vault",
            "Writes hubs, links and satellites from the keys of the sources, with the "
            "history of every row.",
            TRANSFORM,
            (_FROM_INGESTIONS,),
            any_of=("from_pipeline",),
        ),
        Form(
            "dimensional_model",
            "As a star schema",
            "Writes facts and dimensions, from the keys of the sources or from a data "
            "vault of the project.",
            TRANSFORM,
            (
                _FROM_INGESTIONS,
                Field(
                    "from_vault",
                    "Or a data vault",
                    Kind.PIPELINE,
                    choices=("data_vault",),
                ),
            ),
            any_of=("from_pipeline", "from_vault"),
        ),
        Form(
            "reverse_etl_warehouse_to_rdbms",
            "To a database",
            "Sends tables or queries of the warehouse to a database.",
            SEND,
            shared=(
                Field(
                    "destination_type",
                    "Database",
                    Kind.CHOICE,
                    choices=databases,
                    required=True,
                ),
                Field("connection", "Connection", Kind.CONNECTION, required=True),
            ),
            movement=(
                _NAME,
                Field("table", "Table to send", hint="dataset.table"),
                Field("query", "Or a query", Kind.SQL, hint="SELECT ..."),
                Field(
                    "destination",
                    "Destination",
                    hint="schema.table",
                    required=True,
                    help="The table to fill. Its rows with the same key are updated.",
                ),
            ),
            movement_label="Table",
            any_of=("movements",),
        ),
        Form(
            "reverse_etl_warehouse_to_storage",
            "To files",
            "Sends tables or queries of the warehouse as files, to a storage, an SFTP "
            "server or a folder.",
            SEND,
            shared=(
                Field(
                    "destination_type",
                    "Storage",
                    Kind.CHOICE,
                    choices=storage.destination_types(),
                    required=True,
                ),
                Field(
                    "connection",
                    "Connection",
                    Kind.CONNECTION,
                    hint="none for local",
                    help="The one of the storage or of the SFTP server.",
                ),
                Field("format", "Format", Kind.CHOICE, choices=("CSV", "PARQUET")),
                Field("delimiter", "Delimiter of a CSV", hint=","),
            ),
            movement=(
                _NAME,
                Field("table", "Table to send", hint="dataset.table"),
                Field("query", "Or a query", Kind.SQL, hint="SELECT ..."),
                Field("destination", "Folder or file", required=True),
            ),
            movement_label="File",
            any_of=("movements",),
        ),
        Form(
            "synthetic_to_rdbms",
            "Synthetic data",
            "Fills a database with data that looks real, for demos and tests. Each "
            "run adds the rows of its day.",
            SAMPLE,
            shared=(
                Field(
                    "destination_type",
                    "Database",
                    Kind.CHOICE,
                    choices=databases,
                    required=True,
                ),
                Field("connection", "Connection", Kind.CONNECTION, required=True),
            ),
            movement=(
                _NAME,
                Field(
                    "columns",
                    "Columns",
                    hint="name varchar(100), price decimal(8,2)",
                    required=True,
                    help="Name and type. The name says what data to make: email, city...",
                ),
                Field(
                    "references",
                    "Tables it refers to",
                    hint="customers, products",
                    help="Other tables of the list. It gets a foreign key to each.",
                ),
                Field("rows", "Rows at the start", Kind.WHOLE, hint="1000"),
                Field("per_day", "New rows a day", Kind.NUMBER, hint="0"),
                Field(
                    "per_parent",
                    "Or rows per parent",
                    hint="1-5, for each row of the first table it refers to",
                ),
            ),
            movement_label="Table",
            any_of=("movements",),
        ),
    )


def labels() -> dict[str, str]:
    """The field of a request -> what the forms call it."""
    found = {"movements": "the list of the form", "schedule": "Schedule"}
    for form in forms():
        for field in (*form.fields, *form.shared, *form.movement):
            found.setdefault(field.name, f"“{field.label}”")
    return found


class FormError(ApplicationError):
    """A field of the form is empty or wrong."""


def _read(fields: Sequence[Field], values: Mapping, where: str = "") -> dict:
    """The values of ``fields``, without the empty ones."""
    found = {}
    for field in fields:
        value = values.get(field.name)
        if isinstance(value, str):
            value = value.strip()
        if not value:
            if field.required:
                raise FormError(f"{where}Fill in “{field.label}”")
            continue
        if field.kind in (Kind.WHOLE, Kind.NUMBER):
            try:
                value = int(value) if field.kind is Kind.WHOLE else float(value)
            except ValueError:
                raise FormError(
                    f"{where}“{field.label}” is a number, not {value!r}"
                ) from None
        found[field.name] = value
    return found


def read(
    form: Form,
    pipeline_id: str,
    schedule: str,
    start_date: dt.date,
    values: Mapping,
    movements: Sequence[Mapping] = (),
) -> NewPipeline:
    """The request of a filled form."""
    if not pipeline_id.strip():
        raise FormError("Fill in the name of the pipeline")
    given = _read(form.fields, values)
    shared = _read(form.shared, values)
    tables = []
    for position, movement in enumerate(movements, start=1):
        where = f"{form.movement_label} {movement.get('name') or position}: "
        tables.append(_read(form.movement, movement, where))
    if form.any_of and not (tables or set(form.any_of) & set(given)):
        names = {field.name: f"“{field.label}”" for field in form.fields}
        names["movements"] = f"a {form.movement_label.lower()} in the list"
        needed = " or ".join(names[name] for name in form.any_of)
        raise FormError(f"The pipeline needs {needed}")
    if isinstance(given.get("from_pipeline"), str):
        given["from_pipeline"] = (given["from_pipeline"],)
    return NewPipeline(
        id=pipeline_id.strip(),
        type=form.type,
        schedule=schedule.strip() or "none",
        start_date=start_date,
        movements=tuple(tables),
        movement_defaults=shared,
        **given,
    )
