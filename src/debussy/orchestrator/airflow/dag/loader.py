"""Generic loader: one file in the DAGs folder builds a DAG for every pipeline.

Pipelines come from YAML files under ``pipelines_dir`` and from config objects
built in Python and passed in ``pipelines``. Finding and loading them is
orchestrator-neutral and lives in ``debussy.core.config.loading``; this module turns each
one into an Airflow DAG.

Typical DAGs-folder file::

    from debussy.orchestrator.airflow import load_dags

    load_dags(globals(), pipelines_dir="pipelines", environment_file="environment.yaml")

Airflow only parses files that mention both "airflow" and "dag", which the
import above does.
"""

import functools
import logging
import os
import warnings
from collections.abc import Iterable, MutableMapping
from pathlib import Path

from airflow.configuration import conf
from airflow.sdk import DAG

from debussy.core.config.composition import ConfigComposition
from debussy.core.config.loading import (
    Pipeline,
    PipelineSource,
    find_yaml_pipelines,
    python_pipeline,
)
from debussy.core.contracts.workflow import PWorkflowService, build_workflow
from debussy.core.deprecation import DebussyDeprecationWarning
from debussy.orchestrator.airflow.dag.service import AirflowService

log = logging.getLogger(__name__)


def _resolve(path: str | Path, dags_folder: str) -> Path:
    path = Path(path)
    return path if path.is_absolute() else Path(dags_folder) / path


def _check_unique(dag_id: str, source: str, sources: dict[str, str]) -> None:
    if dag_id in sources:
        raise ValueError(
            f"Duplicate dag id {dag_id!r}: defined in {sources[dag_id]} and {source}"
        )
    sources[dag_id] = source


def build_dag(
    config: ConfigComposition,
    composition_cls: type,
    workflow_service: PWorkflowService | None = None,
) -> DAG | list[DAG]:
    """Build the DAG of one pipeline. Rebinds the injected dependencies.

    A pipeline with ``pipeline.split_by_movement: true`` gives a list, one DAG per
    movement.
    """
    return build_workflow(config, composition_cls, workflow_service or AirflowService())


def load_dags(
    namespace: MutableMapping,
    *,
    pipelines_dir: str | Path | None = None,
    environment_file: str | Path | None = None,
    pipelines: Iterable[Pipeline] = (),
    workflow_service: PWorkflowService | None = None,
    strict: bool = False,
) -> list[DAG]:
    """Build one DAG per pipeline and add each to ``namespace`` by its dag id.

    A pipeline with ``pipeline.split_by_movement: true`` gives one DAG per movement,
    ``<pipeline id>.<movement name>``.

    A pipeline that cannot be built is logged and skipped, so that one broken
    pipeline does not hide the DAGs of all the others: Airflow drops every DAG
    of a file whose parsing raises. Pass ``strict=True`` to raise instead, for
    example in tests or CI.

    :param namespace: the module's ``globals()``; Airflow finds DAGs there.
    :param pipelines_dir: folder searched recursively for pipeline YAML files.
        Relative paths are relative to Airflow's ``dags_folder``.
    :param environment_file: environment YAML shared by the YAML pipelines.
    :param pipelines: pipelines defined in Python.
    :param workflow_service: defaults to ``AirflowService``.
    :param strict: raise on the first pipeline that fails to build.
    """
    dags_folder = conf.get("core", "dags_folder")
    os.environ["DEBUSSY__DAGS_FOLDER"] = dags_folder

    found: list[PipelineSource] = []
    if pipelines_dir is not None:
        if environment_file is None:
            raise ValueError("environment_file is required with pipelines_dir")
        found.extend(
            find_yaml_pipelines(
                _resolve(pipelines_dir, dags_folder),
                _resolve(environment_file, dags_folder),
            )
        )
    found.extend(
        PipelineSource("<python>", functools.partial(python_pipeline, pipeline))
        for pipeline in pipelines
    )

    dags: list[DAG] = []
    sources: dict[str, str] = {}
    failed: list[str] = []
    for found_pipeline in found:
        source = found_pipeline.source
        try:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always", DebussyDeprecationWarning)
                config, composition_cls = found_pipeline.load()
            for warning in caught:
                if issubclass(warning.category, DebussyDeprecationWarning):
                    log.warning("%s: %s", source, warning.message)
                else:
                    warnings.warn_explicit(
                        warning.message,
                        warning.category,
                        warning.filename,
                        warning.lineno,
                    )
            _check_unique(config.pipeline.id, source, sources)
            built = build_dag(config, composition_cls, workflow_service)
            built = built if isinstance(built, list) else [built]
            if config.pipeline.split_by_movement:
                for dag in built:
                    _check_unique(dag.dag_id, source, sources)
        except Exception:
            if strict:
                raise
            log.exception("Debussy could not build the pipeline from %s", source)
            failed.append(source)
            continue
        for dag in built:
            namespace[dag.dag_id] = dag
            dags.append(dag)
    if failed:
        log.error(
            "Debussy skipped %d pipeline(s) that failed to build: %s",
            len(failed),
            ", ".join(failed),
        )
    return dags
