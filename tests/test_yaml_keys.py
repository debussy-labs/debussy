"""The keys that an editor of YAML knows, against what loads a pipeline."""

import dataclasses
import json
from pathlib import Path

import pytest

from debussy.core.config.loading import composition_classes
from debussy.core.config.pipeline import LAYOUT_KEYS, NEUTRAL_KEYS
from debussy.core.config.shape import LOADER_KEYS, SOURCE_KEY
from debussy.pipeline.data_ingestion.config import movement_parameters as ingestion
from debussy.pipeline.data_ingestion.config import rdbms
from debussy.pipeline.data_transformation import config as transformation
from debussy.pipeline.data_transformation.modeling import star, vault
from debussy.pipeline.data_transformation.movement_parameters import DbtParameters
from debussy.pipeline.reverse_etl import config as reverse_etl
from debussy.pipeline.reverse_etl.movement_parameters import (
    ReverseEtlMovementParameters,
)
from debussy.pipeline.yaml_keys import (
    Mistake,
    key_at,
    mistakes,
    pipeline_keys,
    syntax_mistake,
)
from debussy.registry.orchestrators import names as orchestrators
from debussy.registry.pipelines import composition_types

ROOT = Path(__file__).parents[1]
EXAMPLES = sorted(ROOT.glob("examples/**/composition*.yaml"))


def keys(kind, *path):
    return set(key_at(path, pipeline_keys(kind)).keys)


def fields(cls):
    return {item.name for item in dataclasses.fields(cls)}


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda path: path.parent.name)
def test_the_examples_have_no_mistake(path):
    assert mistakes(path.read_text(encoding="utf-8")) == []


@pytest.mark.parametrize("kind", sorted(composition_types()))
def test_every_type_has_its_keys(kind):
    shape = composition_classes(kind)[0].yaml_shape
    found = keys(kind)
    assert set(LOADER_KEYS) <= found
    assert ("movements" in found) == shape.has_movements
    assert ("engine" in found) == (shape.engine_key is not None)
    assert (SOURCE_KEY in found) == bool(shape.source_keys)
    if shape.source_keys:
        assert keys(kind, "source") == set(shape.source_keys)
    neutral = {*NEUTRAL_KEYS, *LAYOUT_KEYS, *orchestrators()}
    assert keys(kind, "pipeline") == neutral


def test_the_keys_are_the_ones_of_the_classes():
    movement = ("movements",)
    assert keys("rdbms_ingestion", *movement) == fields(
        ingestion.RdbmsDataIngestionMovementParameters
    )
    assert keys("bigquery_ingestion", *movement) == fields(
        ingestion.BigQueryDataIngestionMovementParameters
    )
    assert keys("sql_transformation", *movement) == transformation._SQL_MOVEMENT_KEYS
    old = {"models", "data", "schema"}
    found = keys("dbt_transformation", *movement, "dbt_run_parameters")
    assert found == fields(DbtParameters) - old
    for kind in ("rdbms", "storage"):
        name = f"reverse_etl_warehouse_to_{kind}"
        assert keys(name, *movement) == fields(ReverseEtlMovementParameters)
        assert keys(name, "engine") == {"type", *reverse_etl.SPARK_CONFIG_KEYS}
    assert keys("rdbms_ingestion", "engine") == {"type", *rdbms.SPARK_CONFIG_KEYS}
    shared = keys(None)
    assert keys("data_vault") - shared == set(vault.KEYS)
    assert keys("dimensional_model") - shared == set(star.KEYS)


def test_the_keys_of_synthetic_data_are_the_ones_of_its_schema():
    path = ROOT / "docs/schemas/synthetic_to_rdbms.schema.json"
    schema = json.loads(path.read_text(encoding="utf-8"))
    parts = schema["$defs"]
    kind = "synthetic_to_rdbms"
    for where, part in (
        ((), schema),
        (("target",), schema["properties"]["target"]),
        (("generator",), schema["properties"]["generator"]),
        (("movements",), parts["movement"]),
        (("movements", "columns"), parts["column"]),
        (("movements", "foreign_keys"), parts["foreignKey"]),
    ):
        assert keys(kind, *where) == set(part["properties"]), where


def test_a_key_that_does_not_exist():
    text = (
        "composition_type: rdbms_ingestion\nmovements:\n  - name: a\n"
        "    extraction_qury: SELECT 1\nother: 1\n"
    )
    assert mistakes(text) == [
        Mistake(
            3,
            4,
            15,
            "extraction_qury is not a key of movements. Did you mean extraction_query?",
        ),
        Mistake(4, 0, 5, "other is not a key of this type of pipeline"),
    ]
    text = "composition_type: data_vault\nlinks:\n  sale: {form: orders}\n"
    assert mistakes(text)[0].message == "form is not a key of sale. Did you mean from?"


def test_what_is_not_checked():
    assert mistakes("composition_type: of_another_package\nany: 1\n") == []
    assert mistakes("- 1") == []
    assert mistakes("a: *nothing") == []
    assert mistakes("composition_type: rdbms_ingestion\ndag_parameters: {x: 1}") == []


def test_what_is_not_yaml():
    assert mistakes("a: 1\nb: c: d")[0] == Mistake(
        1, 4, 1, "Mapping values are not allowed here"
    )
    assert syntax_mistake("a: [1").line == 0
    assert "does not have" in syntax_mistake("a: 1\nb: \x07").message
    assert syntax_mistake("a: ${X|y}") is None


def test_free_keys():
    root = pipeline_keys("rdbms_ingestion")
    assert key_at(("pipeline", "airflow"), root).keys is None
    assert key_at(("pipeline", "airflow", "catchup"), root) is None
    assert key_at(("nothing",), root) is None
