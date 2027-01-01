"""A Debussy 1.x or 2.0 pre-release project in the 2.0 form.

``plan_migration`` reads the files and returns what would change, and what is left to do
by hand. Nothing changes until ``Migration.apply``, which works in place. Migrating the
result again changes nothing.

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
"""

import os
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

from debussy.application.errors import ApplicationError
from debussy.application.migrate.dag_files import (
    LOADER_FILE,
    MOVED,
    debussy_concert_imports,
    has_loader,
    loader_text,
    read_easy_setup,
)
from debussy.application.migrate.pipelines import (
    Migrated,
    is_pipeline,
    migrate_pipeline,
)
from debussy.application.migrate.table_types import (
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


@dataclass(frozen=True)
class Migration:
    """What changes in a project."""

    #: The files that change, or have something left to do by hand.
    files: list[Migrated]
    #: What applies to the whole project.
    notes: list[str]
    dags_folder: Path
    #: The pipelines that a DAG file names and that are not under ``dags_folder``.
    not_found: list[str]

    @property
    def changed(self) -> list[Migrated]:
        return [file for file in self.files if file.changed]

    @property
    def manual_steps(self) -> int:
        """How many things are left to do by hand."""
        steps = sum(len(file.manual) for file in self.files)
        return steps + len(self.notes) + len(self.not_found)

    def apply(self) -> None:
        """Write the changes."""
        for file in self.changed:
            if file.delete:
                file.path.unlink()
            else:
                file.path.write_text(file.new)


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


def plan_migration(paths: list[Path], dags_folder: Path | None = None) -> Migration:
    """What changes in ``paths``, files or folders.

    ``dags_folder`` is what the paths in the DAG files are relative to. Without one, it is
    the folder given, or the current directory.
    """
    for path in paths:
        if not path.exists():
            raise ApplicationError(f"{path} does not exist")
    if dags_folder is None:
        only_a_folder = len(paths) == 1 and paths[0].is_dir()
        dags_folder = paths[0] if only_a_folder else Path.cwd()
    dags_folder = dags_folder.resolve()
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
                    "source": shown_path(setup.path),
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
    return Migration(
        [r for r in results if r.changed or r.manual], notes, dags_folder, missing
    )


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


def shown_path(path: Path) -> str:
    """``path`` from the current directory, when it is in it."""
    try:
        return str(path.resolve().relative_to(Path.cwd()))
    except ValueError:
        return str(path)
