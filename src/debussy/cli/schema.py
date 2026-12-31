"""``debussy schema``: write an ingestion's table definitions, or compare them."""

import sys
from pathlib import Path

from debussy.application.schema import (
    PIPELINE_TYPE,
    Comparison,
    Generated,
    compare,
    generate,
    read_movements,
)
from debussy.application.schema.definition import SourceColumn
from debussy.cli.errors import EXIT_FAILED, EXIT_OK
from debussy.cli.output import add_json_argument, print_json


def add_parser(commands) -> None:
    schema = commands.add_parser(
        "schema",
        help="write an ingestion's table definitions from the source, or compare them",
    )
    actions = schema.add_subparsers(
        dest="schema_command", required=True, metavar="ACTION"
    )
    for name, text in (
        ("generate", "write the table definition of each movement from the source"),
        (
            "check",
            "compare the table definitions with the source: 0 when they match, "
            "1 when they differ, 2 when one cannot be read",
        ),
    ):
        action = actions.add_parser(name, help=text, description=text)
        action.add_argument("pipeline", help=f"a pipeline YAML file ({PIPELINE_TYPE})")
        action.add_argument(
            "--env",
            metavar="FILE",
            help="environment YAML (default: as debussy validate)",
        )
        action.add_argument("--movement", metavar="NAME", help="only this movement")
        if name == "generate":
            action.add_argument(
                "--force", action="store_true", help="overwrite the files that exist"
            )
        else:
            action.add_argument(
                "--strict",
                action="store_true",
                help="also exit with 1 when the source table has a column that the "
                "extraction query does not read",
            )
            add_json_argument(action)


def warn_of_choices(name: str, columns: list[SourceColumn]) -> None:
    """Print a warning for each column of ``name`` whose type needs a choice."""
    for column in columns:
        if column.reason:
            print(
                f"debussy: warning: {name}.{column.name} is written as {column.type} "
                f"with a TODO: {column.reason}",
                file=sys.stderr,
            )


def _print_generated(generated: Generated, out) -> None:
    movement, file = generated.movement, generated.file
    if file is None:
        print(
            f"kept     {movement.name}: its table definition is in the pipeline, "
            "not in a file",
            file=out,
        )
    elif generated.written:
        warn_of_choices(movement.name, movement.columns)
        print(f"wrote    {file}", file=out)
    else:
        print(f"kept     {file} (--force overwrites it)", file=out)
    if generated.to_add:
        print(
            f"         add to the movement {movement.name}: {generated.to_add}",
            file=out,
        )


def _comparison_lines(comparison: Comparison) -> list[str]:
    movement = comparison.movement
    lines = [f"{movement.name}: {'ok' if comparison.ok else 'differs'}"]
    lines += [f"  {difference}" for difference in comparison.differences]
    lines += [
        f"  new      {column.name} ({column.type}): in the source table, not in the "
        "extraction query"
        for column in movement.not_read
    ]
    if movement.not_compared:
        lines.append(f"  not checked for new columns: {movement.not_compared}")
    return lines


def cmd_schema(args, out) -> int:
    path = Path(args.pipeline)
    is_check = args.schema_command == "check"
    movements = read_movements(path, args.env, args.movement, new_columns=is_check)
    if not is_check:
        for generated in generate(path, movements, args.force):
            _print_generated(generated, out)
        return EXIT_OK
    checked = compare(movements, args.strict)
    if args.json:
        print_json(checked.to_dict(), out)
    else:
        for comparison in checked.movements:
            print("\n".join(_comparison_lines(comparison)), file=out)
    return EXIT_OK if checked.ok else EXIT_FAILED
