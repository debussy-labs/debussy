"""``debussy.core.config.loading``: find, load and build pipelines without Airflow."""

from itertools import pairwise
from pathlib import Path

import inject
import pytest

from debussy.core.config import loading
from debussy.core.config.loading import (
    composition_class_for,
    composition_classes,
    composition_type_of,
    find_yaml_pipelines,
    load_yaml_pipeline,
    python_pipeline,
    top_level_value,
)
from debussy.core.contracts.workflow import build_workflow
from debussy.pipeline import COMPOSITION_TYPES
from tests.resource.core_for_testing import DummyDag
from tests.resource.workflow_for_testing import WorkflowServiceForTesting

REPO_ROOT = Path(__file__).resolve().parents[2]
EXAMPLES_DIR = REPO_ROOT / "examples"
ENVIRONMENT_FILE = EXAMPLES_DIR / "environment.yaml"
BIGQUERY_INCR = EXAMPLES_DIR / "data_ingestion/bigquery_ingestion_incr/composition.yaml"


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
    ("text", "expected"),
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

    assert len(sources) == 24
    assert sources == sorted(sources)
    assert all(path.name.startswith("composition") for path in sources)


def test_every_registered_type_has_an_example():
    used = {
        composition_type_of(Path(item.source))
        for item in find_yaml_pipelines(EXAMPLES_DIR, ENVIRONMENT_FILE)
    }
    assert used == set(COMPOSITION_TYPES)


def test_the_pipeline_package_has_only_the_types():
    with pytest.raises(ImportError, match="NOSUCH"):
        from debussy.pipeline import NOSUCH  # noqa: F401


@pytest.mark.parametrize("composition_type", sorted(COMPOSITION_TYPES))
def test_composition_classes_resolve(composition_type):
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
    assert loading.import_object("pathlib:Path") is Path
    with pytest.raises(ValueError, match="module:attribute"):
        loading.import_object("pathlib.Path")


def test_build_a_yaml_pipeline_without_airflow(dags_folder):
    config, composition_cls = load_yaml_pipeline(BIGQUERY_INCR, ENVIRONMENT_FILE)

    service = RecordingWorkflowService()

    workflow = build_workflow(config, composition_cls, service)

    assert isinstance(workflow, DummyDag)
    assert workflow.dag_id == config.pipeline.id
    assert service.edges


def test_python_pipeline(dags_folder):
    config, composition_cls = load_yaml_pipeline(BIGQUERY_INCR, ENVIRONMENT_FILE)

    assert composition_class_for(config) is composition_cls
    assert python_pipeline(config) == (config, composition_cls)
    assert python_pipeline((config, object)) == (config, object)
    with pytest.raises(ValueError, match="No composition is registered"):
        composition_class_for(object())


def test_the_pipeline_folder_is_the_folder_of_the_yaml(tmp_path, monkeypatch):
    """${DEBUSSY__PIPELINE_FOLDER} names files next to the pipeline, wherever
    it is, with no DAGs folder or --root."""
    monkeypatch.delenv("DEBUSSY__DAGS_FOLDER", raising=False)
    source = BIGQUERY_INCR.parent
    pipeline = tmp_path / "elsewhere" / "composition.yaml"
    pipeline.parent.mkdir()
    (pipeline.parent / "table_def_sintetico_incr.yaml").write_text(
        (source / "table_def_sintetico_incr.yaml").read_text()
    )
    pipeline.write_text(BIGQUERY_INCR.read_text())
    assert "${DEBUSSY__PIPELINE_FOLDER}/" in pipeline.read_text()

    config, _ = load_yaml_pipeline(pipeline, ENVIRONMENT_FILE)

    # The schema file next to the copy was found and loaded.
    raw_table = config.movements_parameters[0].raw_table_definition
    assert [field.name for field in raw_table.schema.fields][0] == "data"
    inject.clear()
