"""Find and load pipelines, for any orchestrator.

Pipelines come from two places, and both build the same config objects:

* YAML files. A YAML file is a pipeline when it has a top-level
  ``composition_type`` key (see ``debussy.pipeline.COMPOSITION_TYPES``); other YAML files, such
  as table schemas, are ignored.
* Config objects built in Python.

An orchestrator turns a loaded pipeline into its own workflow with
``debussy.core.contracts.workflow.build_workflow`` and its ``PWorkflowService``: the Airflow orchestrator builds DAGs
(``debussy.orchestrator.airflow.load_dags``), the local orchestrator builds a plan it
runs in-process.

Nothing here imports Airflow. The composition and config classes are imported
only when a pipeline of their type is loaded, because some of them need the
Airflow orchestrator.
"""

import functools
import importlib
import os
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

from debussy.core.config.composition import ConfigComposition
from debussy.pipeline import COMPOSITION_TYPES, RENAMED_COMPOSITION_TYPES

# Keys of a composition YAML file that tell the loader how to build the
# pipeline. The loader reads them; the composition config classes drop them
# when they load the file.
#
# Name of the composition type, for example ``rdbms_ingestion``.
COMPOSITION_TYPE_KEY = "composition_type"
# Prefix of the ``<PREFIX>_WINDOW_START`` and ``<PREFIX>_WINDOW_END`` environment
# variables that the YAML may reference as ``${<PREFIX>_WINDOW_START}``.
ENV_PREFIX_KEY = "os_env_prefix"

LOADER_KEYS = (COMPOSITION_TYPE_KEY, ENV_PREFIX_KEY)


def drop_loader_keys(config: dict) -> dict:
    """Remove the loader keys from a loaded composition YAML, in place."""
    for key in LOADER_KEYS:
        config.pop(key, None)
    return config


#: A pipeline defined in Python: a config object, or a (config, composition
#: class) pair for a composition that is not in ``COMPOSITION_TYPES``.
Pipeline = ConfigComposition | tuple[ConfigComposition, type]

YAML_SUFFIXES = (".yaml", ".yml")
_TOP_LEVEL_KEY = r"^{key}\s*:\s*['\"]?([\w.-]+)['\"]?\s*(?:#.*)?$"


def import_object(path: str):
    """The object at ``"package.module:attribute"``."""
    module_name, _, attribute = path.partition(":")
    if not module_name or not attribute:
        raise ValueError(f"Expected 'module:attribute', got {path!r}")
    return getattr(importlib.import_module(module_name), attribute)


def composition_classes(composition_type: str) -> tuple[type, type]:
    """The (config class, composition class) of a composition type."""
    try:
        config_path, composition_path = COMPOSITION_TYPES[composition_type]
    except KeyError:
        if composition_type in RENAMED_COMPOSITION_TYPES:
            raise ValueError(
                f"{COMPOSITION_TYPE_KEY} {composition_type!r} was renamed to "
                f"{RENAMED_COMPOSITION_TYPES[composition_type]!r} in Debussy 2.0"
            ) from None
        raise ValueError(
            f"unknown {COMPOSITION_TYPE_KEY} {composition_type!r}; "
            f"expected one of {sorted(COMPOSITION_TYPES)}"
        ) from None
    return import_object(config_path), import_object(composition_path)


def top_level_value(text: str, key: str) -> str | None:
    """The value of a top-level scalar ``key`` in YAML ``text``, read without
    parsing the file."""
    match = re.search(_TOP_LEVEL_KEY.format(key=re.escape(key)), text, re.MULTILINE)
    return match.group(1) if match else None


def composition_type_of(path: str | Path) -> str | None:
    """The ``composition_type`` of a YAML file, or None if it is not a
    pipeline."""
    path = Path(path)
    if path.suffix not in YAML_SUFFIXES or not path.is_file():
        return None
    return top_level_value(path.read_text(encoding="utf-8"), COMPOSITION_TYPE_KEY)


#: The variable that holds the folder of the pipeline YAML being loaded.
PIPELINE_FOLDER_VARIABLE = "DEBUSSY__PIPELINE_FOLDER"


def _set_window_variables(env_prefix: str) -> None:
    # The YAML may reference these as ${<prefix>_WINDOW_START}. They are
    # template expressions, rendered by the orchestrator with the run's dates:
    # the run's data interval. Locally data_interval_start defaults to the
    # logical date; on Airflow a cron schedule gives each run the interval from
    # the previous schedule time (debussy.orchestrator.airflow.dag.service).
    os.environ[f"{env_prefix}_WINDOW_START"] = (
        "data_interval_start.strftime('%Y-%m-%d %H:%M:%S')"
    )
    os.environ[f"{env_prefix}_WINDOW_END"] = (
        "data_interval_end.strftime('%Y-%m-%d %H:%M:%S')"
    )


def load_yaml_pipeline(
    path: str | Path, environment_file: str | Path
) -> tuple[ConfigComposition, type]:
    """Load a pipeline YAML file: its config and its composition class."""
    path = Path(path)
    text = path.read_text(encoding="utf-8")
    composition_type = top_level_value(text, COMPOSITION_TYPE_KEY)
    if composition_type is None:
        raise ValueError(f"{path}: not a pipeline, it has no {COMPOSITION_TYPE_KEY}")
    try:
        config_cls, composition_cls = composition_classes(composition_type)
    except ValueError as error:
        raise ValueError(f"{path}: {error}") from None
    env_prefix = top_level_value(text, ENV_PREFIX_KEY)
    if env_prefix:
        _set_window_variables(env_prefix)
    # ${DEBUSSY__PIPELINE_FOLDER} is the folder of the YAML file itself, so a
    # pipeline names its schema files and dbt project relative to itself,
    # wherever the pipelines are (the Airflow DAGs folder or not).
    os.environ[PIPELINE_FOLDER_VARIABLE] = str(path.resolve().parent)
    config = config_cls.load_from_file(
        composition_config_file_path=str(path), env_file_path=str(environment_file)
    )
    return config, composition_cls


def composition_class_for(config: ConfigComposition) -> type:
    """The registered composition class of a config object."""
    for config_path, composition_path in COMPOSITION_TYPES.values():
        if type(config) is import_object(config_path):
            return import_object(composition_path)
    raise ValueError(
        f"No composition is registered for config {type(config).__name__}; "
        "pass a (config, composition class) pair"
    )


def python_pipeline(pipeline: Pipeline) -> tuple[ConfigComposition, type]:
    """The config and composition class of a pipeline defined in Python."""
    if isinstance(pipeline, tuple):
        return pipeline
    return pipeline, composition_class_for(pipeline)


@dataclass(frozen=True)
class PipelineSource:
    """A pipeline found but not loaded yet."""

    #: Where it comes from: a YAML path, or ``"<python>"``.
    source: str
    #: Returns its config and composition class.
    load: Callable[[], tuple[ConfigComposition, type]]


def find_yaml_pipelines(
    pipelines_dir: str | Path, environment_file: str | Path
) -> Iterator[PipelineSource]:
    """Every pipeline YAML file under ``pipelines_dir``, recursively, in path
    order."""
    for path in sorted(Path(pipelines_dir).rglob("*")):
        if composition_type_of(path) is None:
            continue
        yield PipelineSource(
            str(path), functools.partial(load_yaml_pipeline, path, environment_file)
        )
