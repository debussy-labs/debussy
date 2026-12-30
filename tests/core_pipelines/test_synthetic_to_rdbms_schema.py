"""``docs/schemas/synthetic_to_rdbms.schema.json``: the published shape of the
``synthetic_to_rdbms`` pipeline YAML (ADR-0049).

The config class validates a pipeline; the schema is for editors, tools and assistants.
These tests keep the schema a valid JSON Schema, check that the pipelines of the examples
and of the test resources follow it, and that it and the config class refuse the same.
"""

import copy
import json
from pathlib import Path

import pytest
import yaml

from debussy.core.config.loading import load_yaml_pipeline
from debussy.engine.synthetic import columns, definitions
from debussy.routing import rdbms

REPO_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_FILE = REPO_ROOT / "docs/schemas/synthetic_to_rdbms.schema.json"
PIPELINE_FILE = REPO_ROOT / "tests/resource/yaml/synthetic_to_rdbms/retail_oltp.yaml"
EXAMPLES = sorted((REPO_ROOT / "examples").rglob("data_generation/*/composition*.yaml"))
ENVIRONMENT_FILE = REPO_ROOT / "examples/environment.yaml"


@pytest.fixture(scope="module")
def validator():
    jsonschema = pytest.importorskip("jsonschema")
    schema = json.loads(SCHEMA_FILE.read_text())
    jsonschema.Draft202012Validator.check_schema(schema)
    return jsonschema.Draft202012Validator(schema)


@pytest.fixture
def pipeline() -> dict:
    return yaml.safe_load(PIPELINE_FILE.read_text())


def _errors(validator, document) -> list[str]:
    return [error.message for error in validator.iter_errors(document)]


def test_the_test_pipeline_follows_the_schema(validator, pipeline):
    assert _errors(validator, pipeline) == []


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda path: path.parent.name)
def test_the_examples_follow_the_schema(validator, path):
    assert _errors(validator, yaml.safe_load(path.read_text())) == []


def test_the_schema_has_the_names_of_the_code():
    schema = json.loads(SCHEMA_FILE.read_text())
    generator = schema["$defs"]["generator"]
    names = (*columns.GENERATORS, *columns.MODIFIERS)
    assert set(generator["properties"]) == set(names)
    kinds = {kind["required"][0] for kind in generator["oneOf"]}
    assert kinds == set(columns.GENERATORS)
    databases = schema["properties"]["target"]["properties"]["type"]["enum"]
    assert databases == sorted(rdbms.destinations())
    volume = schema["$defs"]["volume"]["properties"]
    assert volume["history"]["default"] == definitions.DEFAULT_HISTORY


def _movement(pipeline: dict, name: str) -> dict:
    return next(m for m in pipeline["movements"] if m["name"] == name)


def _column(movement: dict, name: str) -> dict:
    return next(c for c in movement["columns"] if c["name"] == name)


def _break_composition_type(p):
    p["composition_type"] = "rdbms_ingestion"


def _break_target_type(p):
    p["target"]["type"] = "oracle"


def _put_secret_key_in_target(p):
    p["target"]["password"] = "x"  # noqa: S105 - a placeholder the schema must refuse


def _drop_primary_key(p):
    del _movement(p, "orders")["primary_key"]


def _two_generator_kinds(p):
    _column(_movement(p, "orders"), "total")["generator"]["normal"] = {
        "mean": 1,
        "sd": 1,
    }


def _unknown_generator(p):
    _column(_movement(p, "orders"), "status")["generator"] = {"regex": "[a-z]+"}


def _unknown_column_type(p):
    _column(_movement(p, "orders"), "total")["type"] = "INT64"  # a BigQuery name


def _fraction_above_one(p):
    _column(_movement(p, "customers"), "email")["null_fraction"] = 1.5


def _callable_without_a_module(p):
    _column(_movement(p, "orders"), "total")["generator"] = {
        "callable": {"function": "function"}
    }


def _callable_movement(p):
    _movement(p, "orders")["generator"] = {
        "callable": {"function": "package.module:function"}
    }


def _column_without_generator(p):
    del _column(_movement(p, "orders"), "total")["generator"]


def _drop_volume(p):
    del _movement(p, "orders")["volume"]


def _rows_and_a_volume(p):
    _movement(p, "orders")["rows"] = [{"order_id": 1}]


def _rows_of_a_file_without_a_name(p):
    del _movement(p, "orders")["volume"]
    _movement(p, "orders")["rows"] = {"path": "rows.csv"}


def _children_and_a_rate(p):
    _movement(p, "orders")["volume"]["per_parent"] = {
        "movement": "customers",
        "values": [1],
    }


def _children_without_a_number(p):
    _movement(p, "orders")["volume"] = {"per_parent": {"movement": "customers"}}


def _reference_with_zipf_and_weights(p):
    _column(_movement(p, "orders"), "customer_id")["generator"] = {
        "reference": {"zipf": {"a": 2}, "weights": "weight"}
    }


def _shrinks_to_nothing(p):
    _movement(p, "orders")["volume"]["growth"] = -1


def _drop_start_date(p):
    del p["pipeline"]["start_date"]


def _negative_seed(p):
    p["generator"]["seed"] = -1


def _unknown_key(p):
    p["engine"] = "pandas"


def _two_rates(p):
    _movement(p, "orders")["volume"]["per_day"] = 100


def _short_seasonality(p):
    _movement(p, "orders")["volume"]["seasonality"]["weekday"] = [1.0, 1.0]


def _bad_duration(p):
    _movement(p, "customers")["volume"]["history"] = "2 years"


def _foreign_key_without_movement(p):
    del _movement(p, "orders")["foreign_keys"][0]["references"]["movement"]


@pytest.mark.parametrize(
    "change",
    [
        _break_composition_type,
        _break_target_type,
        _put_secret_key_in_target,
        _drop_primary_key,
        _two_generator_kinds,
        _unknown_generator,
        _unknown_column_type,
        _fraction_above_one,
        _callable_without_a_module,
        _callable_movement,
        _column_without_generator,
        _drop_volume,
        _rows_and_a_volume,
        _rows_of_a_file_without_a_name,
        _children_and_a_rate,
        _children_without_a_number,
        _reference_with_zipf_and_weights,
        _shrinks_to_nothing,
        _drop_start_date,
        _negative_seed,
        _unknown_key,
        _two_rates,
        _short_seasonality,
        _bad_duration,
        _foreign_key_without_movement,
    ],
)
def test_the_schema_and_debussy_refuse(validator, pipeline, change, tmp_path):
    broken = copy.deepcopy(pipeline)
    change(broken)
    assert _errors(validator, broken)
    path = tmp_path / "composition.yaml"
    path.write_text(yaml.safe_dump(broken, sort_keys=False))
    with pytest.raises((TypeError, ValueError)):
        load_yaml_pipeline(path, ENVIRONMENT_FILE)
