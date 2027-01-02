"""``debussy new``: a project, and the pipelines in it."""

import argparse
import datetime as dt
import shlex
from pathlib import Path

from debussy.application.new.pipeline import (
    PIPELINE_TYPES,
    NewPipeline,
    create_pipeline,
)
from debussy.application.new.project import choose_folder, create_project
from debussy.application.project import shown_path
from debussy.interface.cli.errors import EXIT_OK
from debussy.interface.cli.questions import Questions


def _date(text: str) -> dt.date:
    try:
        return dt.date.fromisoformat(text)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"{text!r} is not a date (YYYY-MM-DD)"
        ) from None


class _AddMovement(argparse.Action):
    """Start a movement: the options of a movement after it are its own."""

    def __call__(self, parser, namespace, values, option_string=None):
        namespace.movements = [*(namespace.movements or []), {"name": values}]


class _MovementOption(argparse.Action):
    """An option of the last ``--movement``, or of every one when it comes first."""

    def __call__(self, parser, namespace, values, option_string=None):
        if namespace.movements:
            namespace.movements[-1][self.dest] = values
        else:
            defaults = namespace.movement_defaults or {}
            namespace.movement_defaults = {**defaults, self.dest: values}


def add_parser(commands, add_environment_arguments) -> None:
    new = commands.add_parser(
        "new", help="start a project, with its environment, or a pipeline in one"
    )
    kinds = new.add_subparsers(dest="new_command", required=True, metavar="WHAT")

    project = kinds.add_parser(
        "project",
        help="create a project folder with its environment file",
        description="Create a project folder: its environment file, as debussy init "
        "writes it or the one that is there, the pipelines folder, a README and, for Airflow, the DAGs file.",
    )
    project.add_argument(
        "folder", nargs="?", help="the folder to create (default: it asks)"
    )
    add_environment_arguments(project)
    project.add_argument(
        "--force", action="store_true", help="write in a folder that is not empty"
    )

    pipeline = kinds.add_parser(
        "pipeline",
        help="create a pipeline in the project, from the source's tables, another "
        "pipeline, a template or the tables you name",
        description="Create pipelines/<id>/ in the project. An rdbms_ingestion is "
        "written from the tables of the source database, with their table definitions, "
        "and a bigquery_ingestion from BigQuery tables and queries; "
        "a sql_transformation from the raw tables of an ingestion, and from your SQL; "
        "a data_vault and a dimensional_model from the keys of an ingestion's source; "
        "a dbt_transformation from a dbt project; "
        "a reverse ETL from a template, to review; and synthetic_to_rdbms from the "
        "tables you name.",
    )
    pipeline.add_argument("id", help="the id of the pipeline, and its folder")
    pipeline.add_argument(
        "--type",
        metavar="TYPE",
        help=f"{', '.join(PIPELINE_TYPES)} (default: it asks)",
    )
    pipeline.add_argument(
        "--schedule",
        default="@daily",
        help="a cron expression, a preset such as @hourly, or none (default: @daily)",
    )
    pipeline.add_argument(
        "--start-date", type=_date, metavar="DATE", help="YYYY-MM-DD (default: today)"
    )
    pipeline.add_argument(
        "--no-input",
        action="store_true",
        help="ask nothing: use the options and the defaults",
    )
    pipeline.add_argument(
        "--force", action="store_true", help="overwrite the pipeline if it exists"
    )
    ingestion = pipeline.add_argument_group("rdbms_ingestion")
    ingestion.add_argument(
        "--source",
        metavar="CONNECTION",
        help="the source's connection id (DEBUSSY__CONNECTION__<ID>) or secret URI",
    )
    ingestion.add_argument(
        "--tables",
        metavar="A,B",
        help="the tables to ingest, <table> or <schema>.<table> (default: it asks)",
    )
    ingestion.add_argument(
        "--schema", metavar="NAME", help="the tables' schema (default: the source's)"
    )
    transformation = pipeline.add_argument_group(
        "sql_transformation",
        "A --movement with --query or --query-file writes a table from your SQL. One "
        "with the name of a table of the ingestion sets its --key or --destination.",
    )
    transformation.add_argument(
        "--from-pipeline",
        action="append",
        metavar="ID",
        help="an ingestion of the project, by its id or its YAML file: write a table "
        "from each of its raw tables. A data_vault and a dimensional_model take it too, "
        "once for each ingestion, and read the keys of its source",
    )
    dbt = pipeline.add_argument_group(
        "dbt_transformation",
        "One project needs no --movement: its name is the project's.",
    )
    for option, metavar, text in (
        ("--dbt-project", "DIR", "the folder with the project's dbt_project.yml"),
        (
            "--profiles-dir",
            "DIR",
            "the folder with profiles.yml (default: the project's, when it is there, "
            "else dbt's own)",
        ),
        ("--target", "NAME", "the target of the profile (default: the profile's)"),
        ("--select", "MODELS", "the models to run (default: all)"),
    ):
        dbt.add_argument(
            option,
            action=_MovementOption,
            metavar=metavar,
            default=argparse.SUPPRESS,
            help=text,
        )
    model = pipeline.add_argument_group("dimensional_model")
    model.add_argument(
        "--from-vault",
        metavar="ID",
        help="a data_vault of the project, by its id or its YAML file, in place of "
        "--from-pipeline",
    )
    pipeline.set_defaults(movements=None, movement_defaults=None)
    reverse = pipeline.add_argument_group(
        "reverse ETL, and the other types with a --movement",
        "synthetic_to_rdbms takes --movement, --destination-type and --connection; "
        "bigquery_ingestion takes --movement, --query, --query-file, --table, "
        "--connection and --columns, to not read them from BigQuery; "
        "sql_transformation takes --movement, --query, --query-file and "
        "--destination. The options after a --movement are of that one, and the ones before the first "
        "are of all.",
    )
    reverse.add_argument(
        "--movement",
        action=_AddMovement,
        dest="movements",
        metavar="NAME",
        help="a movement, one per query or table (repeatable; default: it asks)",
    )
    for option, dest, metavar, text in (
        ("--query", "query", "SQL", "the warehouse query"),
        ("--query-file", "query_file", "FILE", "a file with the query"),
        ("--table", "table", "TABLE", "a warehouse table to send whole"),
        (
            "--destination-type",
            "destination_type",
            "TYPE",
            "the destination database or storage",
        ),
        (
            "--destination",
            "destination",
            "WHERE",
            "<schema>.<table>, or a storage URI (default in a sql_transformation: the "
            "trusted dataset, with the movement's name)",
        ),
        ("--connection", "connection", "ID", "the destination's connection id"),
        ("--format", "format", "FORMAT", "CSV (default) or PARQUET, for a storage"),
        ("--delimiter", "delimiter", "TEXT", "of a CSV (default: ,)"),
    ):
        reverse.add_argument(
            option,
            dest=dest,
            action=_MovementOption,
            metavar=metavar,
            default=argparse.SUPPRESS,
            help=text,
        )
    synthetic = pipeline.add_argument_group("synthetic_to_rdbms, for each --movement")
    for option, metavar, kind, text in (
        (
            "--columns",
            "COLUMNS",
            str,
            'such as "name varchar(100), price decimal(8,2)"',
        ),
        ("--references", "A,B", str, "the movements it has a foreign key to"),
        (
            "--key",
            "NAME",
            str,
            "the primary key (default: customer_id for customers). In a "
            "sql_transformation, the key columns A,B of a raw table, to keep the last "
            "version of each row",
        ),
        ("--rows", "N", int, "the rows at the start (default: 1000)"),
        ("--per-day", "N", float, "the new rows of a day, on average (default: 0)"),
        (
            "--per-parent",
            "N-M",
            str,
            "instead of the two above, the rows for each row of its first reference, "
            "such as 1-5",
        ),
    ):
        synthetic.add_argument(
            option,
            action=_MovementOption,
            metavar=metavar,
            type=kind,
            default=argparse.SUPPRESS,
            help=text,
        )


def cmd_new_project(args, out, ask_input=input) -> int:
    questions = Questions(ask_input, args.no_input, out)
    folder = Path(args.folder) if args.folder else choose_folder(questions)
    for file in create_project(folder, dict(args.values), questions, args.force):
        print(f"wrote    {file}", file=out)
    enter = "" if folder.resolve() == Path.cwd().resolve() else f"  cd {folder}\n"
    print(f"\nNext:\n{enter}  debussy new pipeline <id>", file=out)
    return EXIT_OK


def _given(args) -> NewPipeline:
    """What the options say about the pipeline."""
    tables = (name.strip() for name in (args.tables or "").split(","))
    return NewPipeline(
        id=args.id,
        type=args.type,
        schedule=args.schedule,
        start_date=args.start_date,
        overwrite=args.force,
        source=args.source,
        tables=tuple(filter(None, tables)),
        schema=args.schema,
        from_pipeline=tuple(args.from_pipeline or ()),
        from_vault=args.from_vault,
        movements=tuple(args.movements or ()),
        movement_defaults=args.movement_defaults or {},
    )


def cmd_new_pipeline(args, out, ask_input=input) -> int:
    created = create_pipeline(_given(args), Questions(ask_input, args.no_input, out))
    for file in created.files:
        print(f"wrote    {shown_path(file)}", file=out)
    pipeline = shlex.quote(shown_path(created.pipeline))
    start = created.start_date
    print(
        f"\nNext:\n  debussy validate {pipeline}\n"
        f"  debussy run {pipeline} --logical-date {start} "
        f"--data-interval-end {start + dt.timedelta(days=1)}",
        file=out,
    )
    return EXIT_OK


def cmd_new(args, out, ask_input=input) -> int:
    if args.new_command == "project":
        return cmd_new_project(args, out, ask_input)
    return cmd_new_pipeline(args, out, ask_input)
