"""``debussy.core.pipelines``: find, load and build pipelines without Airflow."""

import importlib.util
from itertools import pairwise
from pathlib import Path

import inject
import pytest

from debussy.core import pipelines
from debussy.core.pipelines import (
    COMPOSITION_TYPES,
    build_workflow,
    composition_class_for,
    composition_classes,
    composition_type_of,
    find_yaml_pipelines,
    load_yaml_pipeline,
    python_pipeline,
    top_level_value,
)
from tests.resource.core_for_testing import DummyDag
from tests.resource.workflow_for_testing import WorkflowServiceForTesting

REPO_ROOT = Path(__file__).resolve().parents[2]
EXAMPLES_DIR = REPO_ROOT / "examples"
ENVIRONMENT_FILE = EXAMPLES_DIR / "environment.yaml"
BIGQUERY_INCR = EXAMPLES_DIR / "data_ingestion/bigquery_ingestion_incr/composition.yaml"


def _installed(module: str) -> bool:
    try:
        return importlib.util.find_spec(module) is not None
    except ModuleNotFoundError:  # a parent package is missing
        return False


HAS_AIRFLOW = _installed("airflow")
HAS_BIGQUERY = _installed("google.cloud.bigquery")
# What each composition imports beyond the core install.
NEEDS = {
    "bigquery_ingestion": HAS_BIGQUERY,
    "rdbms_ingestion": HAS_BIGQUERY,
    "dbt_transformation": True,
    # These build Airflow objects directly.
    "reverse_etl_bigquery_to_mysql": HAS_AIRFLOW,
    "reverse_etl_bigquery_to_storage": HAS_AIRFLOW,
}
needs_bigquery = pytest.mark.skipif(
    not HAS_BIGQUERY, reason="needs google-cloud-bigquery"
)


class RecordingWorkflowService(WorkflowServiceForTesting):
    """Records the chained groups instead of linking them, since a phrase may
    return its motif's group."""

    def __init__(self):
        self.edges = []

    def chain_tasks(self, *tasks):
        for upstream, downstream in pairwise(tasks):
            self.edges.append((upstream.group_id, downstream.group_id))


@pytest.fixture
def dags_folder(monkeypatch):
    # The examples reference files as ${DEBUSSY__DAGS_FOLDER}/examples/...
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(REPO_ROOT))
    yield
    inject.clear()


@pytest.mark.parametrize(
    "text, expected",
    [
        ("composition_type: rdbms_ingestion\n", "rdbms_ingestion"),
        ("composition_type: 'rdbms_ingestion'  # comment\n", "rdbms_ingestion"),
        ('a: 1\ncomposition_type: "dbt_transformation"\n', "dbt_transformation"),
        ("  composition_type: nested\n", None),
        ("name: x\n", None),
    ],
)
def test_top_level_value(text, expected):
    assert top_level_value(text, "composition_type") == expected


def test_composition_type_of(tmp_path):
    pipeline = tmp_path / "p.yml"
    pipeline.write_text("composition_type: bigquery_ingestion\n")
    schema = tmp_path / "schema.yaml"
    schema.write_text("fields: []\n")
    other = tmp_path / "notes.txt"
    other.write_text("composition_type: bigquery_ingestion\n")

    assert composition_type_of(pipeline) == "bigquery_ingestion"
    assert composition_type_of(schema) is None
    assert composition_type_of(other) is None
    assert composition_type_of(tmp_path / "missing.yaml") is None


def test_find_yaml_pipelines_skips_other_yaml_files():
    found = list(find_yaml_pipelines(EXAMPLES_DIR, ENVIRONMENT_FILE))
    sources = [Path(item.source) for item in found]

    assert len(sources) == 12
    assert sources == sorted(sources)
    assert all(path.name.startswith("composition") for path in sources)


def test_every_registered_type_has_an_example():
    used = {
        composition_type_of(Path(item.source))
        for item in find_yaml_pipelines(EXAMPLES_DIR, ENVIRONMENT_FILE)
    }
    assert used == set(COMPOSITION_TYPES)


@pytest.mark.parametrize("composition_type", sorted(COMPOSITION_TYPES))
def test_composition_classes_resolve(composition_type):
    if not NEEDS[composition_type]:
        pytest.skip("this composition needs packages that are not installed")
    config_cls, composition_cls = composition_classes(composition_type)
    assert hasattr(config_cls, "load_from_file")
    assert hasattr(composition_cls, "auto_play")


def test_unknown_composition_type():
    with pytest.raises(ValueError, match="unknown composition_type 'nope'"):
        composition_classes("nope")


def test_load_yaml_pipeline_rejects_a_file_that_is_not_a_pipeline(tmp_path):
    path = tmp_path / "schema.yaml"
    path.write_text("fields: []\n")
    with pytest.raises(ValueError, match="not a pipeline"):
        load_yaml_pipeline(path, ENVIRONMENT_FILE)


def test_load_yaml_pipeline_names_the_file_on_unknown_type(tmp_path):
    path = tmp_path / "p.yaml"
    path.write_text("composition_type: nope\n")
    with pytest.raises(ValueError, match=r"p\.yaml: unknown composition_type"):
        load_yaml_pipeline(path, ENVIRONMENT_FILE)


def test_import_object():
    assert pipelines.import_object("pathlib:Path") is Path
    with pytest.raises(ValueError, match="module:attribute"):
        pipelines.import_object("pathlib.Path")


@needs_bigquery
def test_build_a_yaml_pipeline_without_airflow(dags_folder):
    config, composition_cls = load_yaml_pipeline(BIGQUERY_INCR, ENVIRONMENT_FILE)

    service = RecordingWorkflowService()

    workflow = build_workflow(config, composition_cls, service)

    assert isinstance(workflow, DummyDag)
    assert workflow.dag_id == config.dag_parameters.dag_id
    assert service.edges


@needs_bigquery
def test_python_pipeline(dags_folder):
    config, composition_cls = load_yaml_pipeline(BIGQUERY_INCR, ENVIRONMENT_FILE)

    assert composition_class_for(config) is composition_cls
    assert python_pipeline(config) == (config, composition_cls)
    assert python_pipeline((config, object)) == (config, object)
    with pytest.raises(ValueError, match="No composition is registered"):
        composition_class_for(object())
