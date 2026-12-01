"""Generic loader: one file in the DAGs folder builds a DAG for every pipeline.

Pipelines come from YAML files under ``pipelines_dir`` and from config objects
built in Python and passed in ``pipelines``. Finding and loading them is
engine-neutral and lives in ``debussy.core.pipelines``; this module turns each
one into an Airflow DAG.

Typical DAGs-folder file::

    from debussy.backends.airflow import load_dags

    load_dags(globals(), pipelines_dir="pipelines", environment_file="environment.yaml")

Airflow only parses files that mention both "airflow" and "dag", which the
import above does.
"""

import functools
import logging
import os
from pathlib import Path
from typing import Dict, Iterable, List, MutableMapping, Optional, Union

from airflow.configuration import conf
from airflow.sdk import DAG

from debussy.backends.airflow.service import AirflowService
from debussy.core.pipelines import (
    Pipeline,
    PipelineSource,
    build_workflow,
    find_yaml_pipelines,
    python_pipeline,
)
from debussy.core.service.workflow.protocol import PWorkflowService
from debussy.core.config.config_composition import ConfigComposition

log = logging.getLogger(__name__)


def _resolve(path: Union[str, Path], dags_folder: str) -> Path:
    path = Path(path)
    return path if path.is_absolute() else Path(dags_folder) / path


def build_dag(
    config: ConfigComposition,
    composition_cls: type,
    workflow_service: Optional[PWorkflowService] = None,
) -> DAG:
    """Build the DAG of one pipeline. Rebinds the injected dependencies."""
    return build_workflow(config, composition_cls, workflow_service or AirflowService())


def load_dags(
    namespace: MutableMapping,
    *,
    pipelines_dir: Union[str, Path, None] = None,
    environment_file: Union[str, Path, None] = None,
    pipelines: Iterable[Pipeline] = (),
    workflow_service: Optional[PWorkflowService] = None,
    strict: bool = False,
) -> List[DAG]:
    """Build one DAG per pipeline and add each to ``namespace`` by its dag id.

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

    found: List[PipelineSource] = []
    if pipelines_dir is not None:
        if environment_file is None:
            raise ValueError("environment_file is required with pipelines_dir")
        found.extend(
            find_yaml_pipelines(
                _resolve(pipelines_dir, dags_folder),
                _resolve(environment_file, dags_folder),
            )
        )
    for pipeline in pipelines:
        found.append(
            PipelineSource("<python>", functools.partial(python_pipeline, pipeline))
        )

    dags: List[DAG] = []
    sources: Dict[str, str] = {}
    failed: List[str] = []
    for found_pipeline in found:
        source = found_pipeline.source
        try:
            config, composition_cls = found_pipeline.load()
            dag_id = config.dag_parameters.dag_id
            if dag_id in sources:
                raise ValueError(
                    f"Duplicate dag id {dag_id!r}: "
                    f"defined in {sources[dag_id]} and {source}"
                )
            sources[dag_id] = source
            dag = build_dag(config, composition_cls, workflow_service)
        except Exception:
            if strict:
                raise
            log.exception("Debussy could not build the pipeline from %s", source)
            failed.append(source)
            continue
        namespace[dag.dag_id] = dag
        dags.append(dag)
    if failed:
        log.error(
            "Debussy skipped %d pipeline(s) that failed to build: %s",
            len(failed),
            ", ".join(failed),
        )
    return dags
