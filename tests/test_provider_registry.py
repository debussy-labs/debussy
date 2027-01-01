"""The core, the orchestrators and the neutral packages
(``debussy.routing`` and ``debussy.connections``) read what each provider
declares: none of them, nor the shipped pipelines, imports a provider package. With the
engines, they name no provider, cloud, warehouse or database."""

import ast
import re
import tomllib
from pathlib import Path

import pytest

from debussy.registry import (
    engines,
    entry_points,
    orchestrators,
    pipelines,
    providers,
)

PACKAGE = Path(__file__).resolve().parents[1] / "src" / "debussy"
#: An import of a provider package, through its kind (``debussy.provider.cloud``...).
PROVIDER_IMPORT = re.compile(
    r"^\s*(from|import)\s+debussy\.provider\.(cloud|platform|database|transfer)\b",
    re.MULTILINE,
)
#: The packages that route to providers by their declarations.
NEUTRAL = ["routing", "connections"]
#: The part of an orchestrator that uses the providers' own functions.
INTEGRATIONS = PACKAGE / "orchestrator" / "airflow" / "integrations"


@pytest.mark.parametrize(
    "folder",
    [
        "core",
        "engine",
        "orchestrator",
        "pipeline",
        "application",
        "interface",
        *NEUTRAL,
    ],
)
def test_no_provider_package_is_imported(folder):
    offenders = [
        path.relative_to(PACKAGE).as_posix()
        for path in (PACKAGE / folder).rglob("*.py")
        if INTEGRATIONS not in path.parents
        and PROVIDER_IMPORT.search(path.read_text(encoding="utf-8"))
    ]
    assert offenders == []


#: Names of providers, clouds, warehouses and databases.
PROVIDER_NAME = re.compile(
    r"\bgcp\b|\bgs\b|gs://|google|bigquery|dataproc|duckdb|nocloud|\baws\b|"
    r"\bs3\b|azure|snowflake|databricks|redshift|actian|ingres|sftp|"
    r"mysql|mariadb|postgres|mssql|sql ?server|sqlite|oracle|\bdb2\b|informix",
    re.IGNORECASE,
)


def _entry_points(group):
    """The packages ``pyproject.toml`` names in ``group``."""
    project = tomllib.loads((PACKAGE.parents[1] / "pyproject.toml").read_text("utf-8"))
    return project["project"]["entry-points"][group]


def _code_strings(tree):
    """The string constants of a module, without its docstrings."""
    docstrings = {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(
            node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef
        )
        and node.body
        and isinstance(node.body[0], ast.Expr)
        and isinstance(node.body[0].value, ast.Constant)
    }
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and id(node) not in docstrings
        ):
            yield node


def test_the_kinds_cover_every_provider():
    """A provider package sits under a kind, so the import check above sees
    every one of them."""
    kinds = {
        package.split(".")[2] for package in _entry_points(providers.GROUP).values()
    }
    assert kinds <= {"cloud", "platform", "database", "transfer"}


#: Modules that name a provider, and why.
NAMES_A_PROVIDER = {
    # Spark jobs: they run where Debussy is not installed, so they read no declaration.
    "engine/spark/rdbms_to_storage.py",
    "engine/spark/storage_to_rdbms.py",
    # dbt has an adapter per warehouse: the error names the extra of one, and the
    # operator fills the BigQuery one's credentials.
    "engine/dbt/run.py",
    "orchestrator/airflow/operators/dbt.py",
}


@pytest.mark.parametrize("folder", ["core", "engine", "orchestrator", *NEUTRAL])
def test_names_no_provider(folder):
    offenders = []
    for path in sorted((PACKAGE / folder).rglob("*.py")):
        name = path.relative_to(PACKAGE).as_posix()
        if name in NAMES_A_PROVIDER or INTEGRATIONS in path.parents:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        offenders += [
            f"{name}:{node.lineno}: {node.value!r}"
            for node in _code_strings(tree)
            if PROVIDER_NAME.search(node.value)
        ]
    assert offenders == []


def test_the_local_orchestrator_registers_the_declared_actions():
    from debussy.orchestrator.local.actions import actions

    declared = providers.declared("LOCAL_ACTIONS")
    assert "dataproc.create_cluster" in declared
    for name in declared:
        assert actions.resolve(name)


def test_only_the_airflow_orchestrator_imports_airflow():
    """A provider that needs something of Airflow has it in
    ``debussy.orchestrator.airflow.integrations``."""
    violations = []
    for path in PACKAGE.rglob("*.py"):
        if PACKAGE / "orchestrator" / "airflow" in path.parents:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and not node.level and node.module:
                modules = [node.module]
            else:
                continue
            if any(module.split(".")[0] == "airflow" for module in modules):
                violations.append(f"{path.relative_to(PACKAGE)}:{node.lineno}")
    assert not violations, violations


def _import_path(path):
    return ".".join(path.relative_to(PACKAGE.parent).with_suffix("").parts)


def test_every_airflow_integration_is_registered():
    found = {_import_path(path) for path in INTEGRATIONS.glob("*.py")}
    assert found == set(
        _entry_points(orchestrators.AIRFLOW_INTEGRATIONS_GROUP).values()
    )


def test_every_orchestrator_is_registered():
    folders = {path.name for path in (PACKAGE / "orchestrator").iterdir()}
    assert set(_entry_points(orchestrators.GROUP)) == folders - {
        "__init__.py",
        "__pycache__",
    }


def test_every_pipeline_package_is_registered():
    found = {
        f"debussy.pipeline.{path.name}"
        for path in (PACKAGE / "pipeline").iterdir()
        if path.is_dir() and path.name != "__pycache__"
    }
    assert found == set(_entry_points(pipelines.GROUP).values())


@pytest.mark.parametrize(
    "group",
    [
        providers.GROUP,
        engines.GROUP,
        pipelines.GROUP,
        orchestrators.GROUP,
        orchestrators.TASK_CONNECTIONS_GROUP,
        orchestrators.AIRFLOW_INTEGRATIONS_GROUP,
    ],
)
def test_the_installed_entry_points_are_the_ones_of_pyproject(group):
    """If this fails in a clone, install it again (``uv pip install -e .``)."""
    installed = {
        name: entry.value
        for name, entry in entry_points.entries(group).items()
        if entry.dist.name == "debussy"
    }
    assert installed == _entry_points(group)


#: Names of engines.
ENGINE_NAME = re.compile(r"spark|pandas|polars|beam", re.IGNORECASE)
#: The contract of the spark.* actions names its engine by design.
ENGINE_CONTRACTS = {"core/contracts/actions/spark.py"}


def test_the_core_names_no_engine():
    """The engine packages declare their environment section and init
    questions (``debussy.engine``), so the core reads them and names none."""
    offenders = []
    for path in sorted((PACKAGE / "core").rglob("*.py")):
        name = path.relative_to(PACKAGE).as_posix()
        if name in ENGINE_CONTRACTS:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        offenders += [
            f"{name}:{node.lineno}: {node.value!r}"
            for node in _code_strings(tree)
            if ENGINE_NAME.search(node.value)
        ]
    assert offenders == []
