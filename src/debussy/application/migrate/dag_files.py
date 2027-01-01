"""Debussy 1.x DAG files (``.py``), read with ``ast`` and never imported.

A file that only calls ``airflow_easy_setup(...)`` and plays the composition
tells which YAML it loads, its ``composition_type`` and ``os_env_prefix``;
in 2.0 one ``load_dags`` file replaces all of them. Other files that import
``debussy_concert`` are left alone and reported.
"""

import ast
from dataclasses import dataclass
from pathlib import Path
from typing import TypeGuard

#: ``airflow_easy_setup``'s parameters, in order.
EASY_SETUP_PARAMETERS = (
    "rel_path_env_file",
    "rel_path_composition_file",
    "composition_type",
    "composition_cls",
    "composition_config_cls",
    "os_env_prefix",
)
#: The 1.x composition classes and their composition types.
KNOWN_CLASSES = {
    "BigQueryIngestionComposition": "bigquery_ingestion",
    "RdbmsIngestionComposition": "rdbms_ingestion",
    "DbtTransformationComposition": "dbt_transformation",
    "BigQueryToMysql": "reverse_etl_bigquery_to_mysql",
    "ReverseEtlBigQueryToStorageComposition": "reverse_etl_bigquery_to_storage",
}
#: The loader file ``debussy migrate`` writes into the DAGs folder.
LOADER_FILE = "debussy_dags.py"
#: Where the 1.x names moved (docs/migration.md, section 6).
MOVED = "docs/migration.md, section 6 (or section 4 for setup code)"


@dataclass
class EasySetup:
    path: Path
    #: The YAML file and environment file, relative to the DAGs folder.
    composition_file: str
    env_file: str | None
    composition_type: str | None
    os_env_prefix: str | None
    #: Only the setup call and the play: the file can go.
    simple: bool


def _constant(node) -> str | None:
    return (
        node.value
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
        else None
    )


def _is_easy_setup(node) -> TypeGuard[ast.Call]:
    if not isinstance(node, ast.Call):
        return False
    func = node.func
    name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)
    return name == "airflow_easy_setup"


def read_easy_setup(path: Path, text: str) -> EasySetup | None:
    """The ``airflow_easy_setup`` call of a DAG file, or None."""
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return None
    call = next((n for n in ast.walk(tree) if _is_easy_setup(n)), None)
    if call is None:
        return None
    arguments = dict(zip(EASY_SETUP_PARAMETERS, call.args, strict=False))
    arguments.update({k.arg: k.value for k in call.keywords if k.arg})
    composition_file = _constant(arguments.get("rel_path_composition_file"))
    if composition_file is None:
        return None
    composition_type = _constant(arguments.get("composition_type"))
    custom = False
    if "composition_cls" in arguments or "composition_config_cls" in arguments:
        node = arguments.get("composition_cls")
        name = node.id if isinstance(node, ast.Name) else None
        if composition_type is None and name in KNOWN_CLASSES:
            composition_type = KNOWN_CLASSES[name]
        else:
            custom = True
    return EasySetup(
        path=path,
        composition_file=composition_file,
        env_file=_constant(arguments.get("rel_path_env_file")),
        composition_type=composition_type,
        os_env_prefix=_constant(arguments.get("os_env_prefix")),
        simple=not custom and _only_setup(tree),
    )


def _only_setup(tree: ast.Module) -> bool:
    """Imports from ``debussy_concert``, the setup call and plays of the composition.

    The plays are ``auto_play()``, ``play(...)`` and ``build(...)``.
    """
    for node in tree.body:
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant):
            continue  # docstring
        if isinstance(node, ast.ImportFrom) and (node.module or "").startswith(
            "debussy_concert"
        ):
            continue
        if isinstance(node, ast.Assign | ast.Expr):
            value = node.value
            if _is_easy_setup(value):
                continue
            if all(
                isinstance(n, ast.Name | ast.Attribute | ast.Call | ast.Load)
                for n in ast.walk(value)
            ):
                continue
        return False
    return True


def debussy_concert_imports(text: str) -> list[tuple[int, str]]:
    """``(line, module)`` of each ``debussy_concert`` import."""
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return []
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            if node.module and node.module.startswith("debussy_concert"):
                found.append((node.lineno, node.module))
        elif isinstance(node, ast.Import):
            found.extend(
                (node.lineno, alias.name)
                for alias in node.names
                if alias.name.startswith("debussy_concert")
            )
    return found


def has_loader(text: str) -> bool:
    return "load_dags" in text and "debussy.orchestrator.airflow" in text


def loader_text(groups: dict[str | None, list[str]]) -> str:
    """The 2.0 loader: one ``load_dags`` call per environment file.

    Each call is over the folder that holds its pipelines (paths relative to the DAGs
    folder).
    """
    lines = [
        '"""Debussy pipelines: one DAG per pipeline YAML file (written by',
        '`debussy migrate`, replacing the airflow_easy_setup DAG files)."""',
        "",
        "from debussy.orchestrator.airflow import load_dags",
        "",
    ]
    for env_file, yaml_files in groups.items():
        folder = _common_folder(yaml_files)
        lines.append("load_dags(")
        lines.append("    globals(),")
        lines.append(f"    pipelines_dir={folder!r},")
        lines.append(f"    environment_file={env_file or 'environment.yaml'!r},")
        lines.append(")")
    return "\n".join(lines) + "\n"


def _common_folder(files: list[str]) -> str:
    parents = [Path(f).parent.parts for f in files]
    common = []
    for parts in zip(*parents, strict=False):
        if len(set(parts)) != 1:
            break
        common.append(parts[0])
    return "/".join(common) or "."
