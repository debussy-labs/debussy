"""``debussy migrate``: rewrite a 1.x or 2.0 pre-release project for 2.0.

Without ``--write`` it prints what it would do and what is left to do by hand.
"""

import difflib
from pathlib import Path

from debussy.application.migrate import plan_migration
from debussy.application.migrate.pipelines import Migrated
from debussy.application.project import shown_path
from debussy.interface.cli.errors import EXIT_FAILED, EXIT_OK


def add_parser(commands) -> None:
    migrate = commands.add_parser(
        "migrate",
        help="rewrite a 1.x project (pipelines, DAG files, environment) for 2.0",
        description="Rewrite Debussy 1.x and 2.0 pre-release files for 2.0: "
        "pipeline YAML files, table definitions, airflow_easy_setup DAG files and "
        "environment files in the flat layout. Without --write it changes nothing and prints "
        "what it would do.",
    )
    migrate.add_argument("paths", nargs="+", metavar="PATH", help="files or folders")
    migrate.add_argument(
        "--write", action="store_true", help="apply the changes (default: only show)"
    )
    migrate.add_argument(
        "--check",
        action="store_true",
        help="exit with 1 when anything would change (for CI)",
    )
    migrate.add_argument(
        "--diff", action="store_true", help="also print a unified diff of each file"
    )
    migrate.add_argument(
        "--dags-folder",
        metavar="DIR",
        help="the folder ${DEBUSSY_CONCERT__DAGS_FOLDER} and the rel_path_* "
        "arguments of airflow_easy_setup stood for (default: the folder given, "
        "or the current directory)",
    )


def _print_file(file: Migrated, diff: bool, out) -> None:
    name = shown_path(file.path)
    print(name, file=out)
    for change in file.changes:
        print(f"  - {change}", file=out)
    for step in file.manual:
        print(f"  ! {step}", file=out)
    if diff and file.changed:
        out.writelines(
            difflib.unified_diff(
                file.old.splitlines(keepends=True),
                file.new.splitlines(keepends=True),
                fromfile=f"a/{name}",
                tofile=f"b/{name}",
            )
        )


def cmd_migrate(args, out) -> int:
    migration = plan_migration(
        [Path(path) for path in args.paths],
        Path(args.dags_folder) if args.dags_folder else None,
    )
    for file in migration.files:
        _print_file(file, args.diff, out)
    for note in migration.notes:
        print(f"! {note}", file=out)
    for name in migration.not_found:
        print(
            f"! {name} (named by an airflow_easy_setup call) is not under "
            f"{shown_path(migration.dags_folder)}: pass --dags-folder",
            file=out,
        )
    changed = len(migration.changed)
    if args.write:
        migration.apply()
    verb = "Changed" if args.write else "Would change"
    summary = (
        f"{verb} {changed} file(s); {migration.manual_steps} step(s) left to do by hand"
    )
    if changed and not args.write:
        summary += ". Run with --write to apply"
    print(summary + ".", file=out)
    if args.check and changed and not args.write:
        return EXIT_FAILED
    return EXIT_OK
