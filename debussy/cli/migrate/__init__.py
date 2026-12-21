"""``debussy migrate``: a Debussy 1.x or 2.0 pre-release project in the 2.0 form.

It works in place.

* Pipeline YAML files (``pipelines``): ``composition_type`` from their DAG
  file, ``pipeline:`` instead of ``dag_parameters:``, Airflow 3 template
  names, ``DEBUSSY__`` variables, the Spark settings.
* DAG files (``dag_files``): the ``airflow_easy_setup`` ones are deleted and
  one ``load_dags`` file replaces them; other files that import
  ``debussy_concert`` are reported.
* Table definitions, in files or in a pipeline: ISO SQL column types
  (``table_types``).
* Environment files in the flat layout: the layered layout
  (``debussy.core.config.environment.migration``).

Without ``--write`` nothing changes: the command prints what it would do and
what is left to do by hand. Running it again on its output changes nothing.
"""

import difflib
import os
import re
from pathlib import Path

import yaml

from debussy.cli.errors import EXIT_FAILED, EXIT_OK, CliError
from debussy.cli.migrate.dag_files import (
    LOADER_FILE,
    MOVED,
    debussy_concert_imports,
    has_loader,
    loader_text,
    read_easy_setup,
)
from debussy.cli.migrate.pipelines import Migrated, is_pipeline, migrate_pipeline
from debussy.cli.migrate.table_types import (
    is_table_definition,
    migrate_table_types,
    python_definitions,
)
from debussy.core.config.environment.migration import FLAT_KEYS, flat_to_layered_yaml

#: Files read: pipelines, environments, table schemas, dbt projects, DAGs.
TEXT_SUFFIXES = (".yaml", ".yml", ".py", ".sql")
#: The 1.x variable prefix.
CONCERT_PREFIX = re.compile(r"\bDEBUSSY_CONCERT__")
#: Folders never scanned.
SKIPPED_FOLDERS = {".git", ".venv", "venv", "node_modules", "__pycache__", ".debussy"}
ENV_HEADER = (
    "# Debussy environment, converted by `debussy migrate` from the flat layout of\n"
    "# earlier versions (the comments of the old file were not kept).\n"
)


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


def _files(paths: list[Path]):
    for path in paths:
        if path.is_file():
            yield path
            continue
        for root, folders, names in os.walk(path):
            folders[:] = sorted(f for f in folders if f not in SKIPPED_FOLDERS)
            for name in sorted(names):
                yield Path(root) / name


def _is_flat_environment(text: str) -> bool:
    try:
        values = yaml.safe_load(text)
    except yaml.YAMLError:
        return False
    return (
        isinstance(values, dict)
        and bool(set(values) & FLAT_KEYS)
        and not set(values) & {"layers", "providers", "composition_type"}
    )


def migrate_paths(
    paths: list[Path], dags_folder: Path
) -> tuple[list[Migrated], list[str]]:
    """What ``debussy migrate`` changes in ``paths``.

    The migrated files and the notes that apply to the whole project.
    """
    files = list(dict.fromkeys(_files(paths)))
    texts = {}
    for path in files:
        if path.suffix in TEXT_SUFFIXES:
            try:
                texts[path] = path.read_text()
            except (UnicodeDecodeError, OSError):
                continue
    setups = {}
    for path, text in texts.items():
        if path.suffix == ".py":
            setup = read_easy_setup(path, text)
            if setup is not None:
                setups[path] = setup
    by_yaml = {(dags_folder / s.composition_file).resolve(): s for s in setups.values()}
    results: list[Migrated] = []
    notes: list[str] = []
    for path, text in texts.items():
        if path.suffix == ".py":
            results.append(_migrate_python(path, text, setups.get(path)))
        elif path.suffix == ".sql" or not (
            is_pipeline(text) or _is_flat_environment(text)
        ):
            migrated = Migrated(path, text, text)
            if CONCERT_PREFIX.search(text):
                migrated.new = CONCERT_PREFIX.sub("DEBUSSY__", text)
                migrated.changes.append(
                    "DEBUSSY_CONCERT__<NAME> variables -> DEBUSSY__<NAME>"
                )
            if path.suffix != ".sql" and is_table_definition(migrated.new):
                migrate_table_types(migrated)
            results.append(migrated)
        elif is_pipeline(text):
            setup = by_yaml.get(path.resolve())
            info = None
            if setup is not None:
                info = {
                    "composition_type": setup.composition_type,
                    "os_env_prefix": setup.os_env_prefix,
                    "source": _shown(setup.path),
                }
            migrated = migrate_pipeline(path, text, info, dags_folder)
            results.append(migrate_table_types(migrated))
        elif _is_flat_environment(text):
            new = ENV_HEADER + flat_to_layered_yaml(yaml.safe_load(text))
            results.append(
                Migrated(
                    path,
                    text,
                    new,
                    changes=[
                        "flat environment layout -> providers, warehouse, layers, engines"
                    ],
                    manual=["the comments of the old environment file were not kept"],
                )
            )
    removed = [s for s in setups.values() if s.simple]
    if removed:
        loader = dags_folder / LOADER_FILE
        existing = loader.read_text() if loader.exists() else ""
        if any(has_loader(t) for p, t in texts.items() if p.suffix == ".py"):
            notes.append(
                "a load_dags file exists already: check that it covers the "
                "pipelines of the deleted DAG files"
            )
        elif not existing:
            groups: dict[str | None, list[str]] = {}
            for setup in removed:
                groups.setdefault(setup.env_file, []).append(setup.composition_file)
            results.append(
                Migrated(
                    loader,
                    "",
                    loader_text(groups),
                    changes=["new loader: one DAG per pipeline YAML file (load_dags)"],
                )
            )
    missing = [
        s.composition_file
        for s in setups.values()
        if not (dags_folder / s.composition_file).exists()
    ]
    notes.extend(
        f"{name} (named by an airflow_easy_setup call) is not under "
        f"{_shown(dags_folder)}: pass --dags-folder"
        for name in missing
    )
    return [r for r in results if r.changed or r.manual], notes


def _migrate_python(path: Path, text: str, setup) -> Migrated:
    migrated = Migrated(path, text, text)
    if setup is not None and setup.simple:
        migrated.delete = True
        migrated.new = ""
        migrated.changes.append(
            f"deleted: {LOADER_FILE} loads {setup.composition_file} instead"
        )
        return migrated
    for line, module in debussy_concert_imports(text):
        migrated.manual.append(
            f"line {line}: import of {module}: Debussy 2.0 moved it ({MOVED})"
        )
    migrated.manual.extend(python_definitions(path, text))
    return migrated


def _shown(path: Path) -> str:
    try:
        return str(path.resolve().relative_to(Path.cwd()))
    except ValueError:
        return str(path)


def cmd_migrate(args, out) -> int:
    paths = [Path(p) for p in args.paths]
    for path in paths:
        if not path.exists():
            raise CliError(f"{path} does not exist")
    if args.dags_folder:
        dags_folder = Path(args.dags_folder)
    elif len(paths) == 1 and paths[0].is_dir():
        dags_folder = paths[0]
    else:
        dags_folder = Path.cwd()
    results, notes = migrate_paths(paths, dags_folder.resolve())
    changed = [r for r in results if r.changed]
    manual = sum(len(r.manual) for r in results) + len(notes)
    for result in results:
        print(_shown(result.path), file=out)
        for change in result.changes:
            print(f"  - {change}", file=out)
        for step in result.manual:
            print(f"  ! {step}", file=out)
        if args.diff and result.changed:
            out.writelines(
                difflib.unified_diff(
                    result.old.splitlines(keepends=True),
                    result.new.splitlines(keepends=True),
                    fromfile=f"a/{_shown(result.path)}",
                    tofile=f"b/{_shown(result.path)}",
                )
            )
    for note in notes:
        print(f"! {note}", file=out)
    if args.write:
        for result in changed:
            if result.delete:
                result.path.unlink()
            else:
                result.path.write_text(result.new)
    verb = "Changed" if args.write else "Would change"
    summary = f"{verb} {len(changed)} file(s); {manual} step(s) left to do by hand"
    if changed and not args.write:
        summary += ". Run with --write to apply"
    print(summary + ".", file=out)
    if args.check and changed and not args.write:
        return EXIT_FAILED
    return EXIT_OK
