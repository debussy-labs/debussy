"""Find, load and build pipelines, for any orchestrator.

Pipelines come from two places, and both build the same config objects:

* YAML files. A YAML file is a pipeline when it has a top-level
  ``composition_type`` key (see ``COMPOSITION_TYPES``); other YAML files, such
  as table schemas, are ignored.
* Config objects built in Python.

An orchestrator turns a pipeline into its own workflow with ``build_workflow`` and
its ``PWorkflowService``: the Airflow orchestrator builds DAGs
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

import inject

from debussy.core.config.config_composition import ConfigComposition
from debussy.core.config.loader_keys import COMPOSITION_TYPE_KEY, ENV_PREFIX_KEY
from debussy.core.service.workflow.protocol import PWorkflowService

#: composition_type -> (config class, composition class), as
#: ``"module:attribute"`` import paths. A composition class has an
#: ``auto_play()`` method that builds its workflow.
COMPOSITION_TYPES: dict[str, tuple[str, str]] = {
    "bigquery_ingestion": (
        "debussy.pipeline.data_ingestion.config.bigquery_data_ingestion"
        ":ConfigBigQueryDataIngestion",
        "debussy.pipeline.data_ingestion.composition.bigquery_ingestion"
        ":BigQueryIngestionComposition",
    ),
    "rdbms_ingestion": (
        "debussy.pipeline.data_ingestion.config.rdbms_data_ingestion"
        ":ConfigRdbmsDataIngestion",
        "debussy.pipeline.data_ingestion.composition.rdbms_ingestion"
        ":RdbmsIngestionComposition",
    ),
    "dbt_transformation": (
        "debussy.pipeline.data_transformation.config.transform"
        ":ConfigTransformComposition",
        "debussy.pipeline.data_transformation.composition.dbt_transformation"
        ":DbtTransformationComposition",
    ),
    "reverse_etl_warehouse_to_rdbms": (
        "debussy.pipeline.reverse_etl.config.reverse_etl:ConfigReverseEtl",
        "debussy.pipeline.reverse_etl.composition.warehouse_to_rdbms:ReverseEtlWarehouseToRdbmsComposition",
    ),
    "reverse_etl_warehouse_to_storage": (
        "debussy.pipeline.reverse_etl.config.reverse_etl:ConfigReverseEtl",
        "debussy.pipeline.reverse_etl.composition.warehouse_to_storage"
        ":ReverseEtlWarehouseToStorageComposition",
    ),
}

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


#: Composition types of Debussy 1.x renamed in 2.0 -> their new name.
RENAMED_COMPOSITION_TYPES = {
    "reverse_etl_bigquery_to_mysql": "reverse_etl_warehouse_to_rdbms",
    "reverse_etl_bigquery_to_rdbms": "reverse_etl_warehouse_to_rdbms",
    "reverse_etl_bigquery_to_storage": "reverse_etl_warehouse_to_storage",
}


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
    # the previous schedule time (debussy.orchestrator.airflow.service).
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


def build_workflow(
    config: ConfigComposition,
    composition_cls: type,
    workflow_service: PWorkflowService,
):
    """Build one pipeline with ``workflow_service`` and return its workflow
    (a DAG on Airflow). Rebinds the injected dependencies."""

    def inject_fn(binder: inject.Binder):
        binder.bind(PWorkflowService, workflow_service)
        binder.bind(ConfigComposition, config)

    inject.clear_and_configure(inject_fn, bind_in_runtime=False)
    return composition_cls().auto_play()
