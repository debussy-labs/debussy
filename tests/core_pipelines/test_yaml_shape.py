"""``debussy.core.config.shape``: the keys every pipeline YAML shares
(``movements``, ``engine``, ``source``, ``pipeline.description``) and their
old names."""

import warnings
from pathlib import Path

import pytest

from debussy.application.migrate.pipelines import migrate_pipeline
from debussy.core.config.loading import load_yaml_pipeline
from debussy.core.config.pipeline import ConfigPipeline
from debussy.core.config.shape import YamlShape, normalize
from debussy.core.deprecation import DebussyDeprecationWarning
from debussy.pipeline.data_ingestion.config.rdbms import ConfigRdbmsDataIngestion
from debussy.pipeline.data_transformation.config import ConfigDbtTransformation
from debussy.pipeline.reverse_etl.config import ConfigReverseEtl

REPO_ROOT = Path(__file__).resolve().parents[2]
ENVIRONMENT_FILE = REPO_ROOT / "examples" / "environment.yaml"
SQLITE = REPO_ROOT / "examples/data_ingestion/sqlite_sakila_ingestion"
RDBMS = ConfigRdbmsDataIngestion.yaml_shape
REVERSE_ETL = ConfigReverseEtl.yaml_shape
TRANSFORMATION = ConfigDbtTransformation.yaml_shape

#: The sqlite example with the 1.x keys.
OLD_KEYS = {
    "source_type": "sqlite",
    "source_name": "sakila",
    "source_connection": "env:X",
    "extraction_engine": "spark",
    "spark_config": {"runner": "local"},
    "description": "old",
    "pipeline": {"id": "p"},
    "ingestion_parameters": [],
}
NEW_KEYS = {
    "source": {"type": "sqlite", "name": "sakila", "connection": "env:X"},
    "engine": {"type": "spark", "runner": "local"},
    "pipeline": {"id": "p", "description": "old"},
    "movements": [],
}


def _normalized(config: dict, shape: YamlShape = RDBMS) -> dict:
    config = normalize(dict(config), shape, "p.yaml")
    config["pipeline"] = config["pipeline"].neutral()
    return config


def test_the_new_keys_load_without_warnings():
    with warnings.catch_warnings():
        warnings.simplefilter("error", DebussyDeprecationWarning)
        config = _normalized(NEW_KEYS)
    assert config["source_type"] == "sqlite"
    assert config["source_connection"] == "env:X"
    assert config["extraction_engine"] == "spark"
    assert config["spark_config"] == {"runner": "local"}
    assert config["ingestion_parameters"] == []
    assert config["description"] == "old"


def test_the_old_keys_load_with_one_warning_each():
    with pytest.warns(DebussyDeprecationWarning) as caught:
        old = _normalized(OLD_KEYS)
    messages = " ".join(str(warning.message) for warning in caught)
    for key in (
        "source_type",
        "source_name",
        "source_connection",
        "extraction_engine",
        "spark_config",
        "ingestion_parameters",
        "top-level description",
    ):
        assert key in messages
    assert "debussy migrate" in messages
    assert old == _normalized(NEW_KEYS)


@pytest.mark.parametrize(
    ("extra", "match"),
    [
        ({"ingestion_parameters": []}, "Set movements only"),
        ({"spark_config": {}}, "Set engine only"),
        ({"source_name": "x"}, "Set source only"),
    ],
)
def test_both_forms_fail(extra, match):
    with pytest.raises(ValueError, match=match):
        normalize({**NEW_KEYS, **extra}, RDBMS, "p.yaml")


def test_engine_forms():
    short = _normalized({**NEW_KEYS, "engine": "spark"})
    assert short["extraction_engine"] == "spark"
    assert short["spark_config"] == {}
    pandas = _normalized({**NEW_KEYS, "engine": "pandas"})
    assert pandas["extraction_engine"] == "pandas"
    assert "spark_config" not in pandas
    with pytest.raises(ValueError, match="pandas engine takes no settings"):
        normalize({**NEW_KEYS, "engine": {"type": "pandas", "x": 1}}, RDBMS)
    with pytest.raises(ValueError, match="engine.type is required"):
        normalize({**NEW_KEYS, "engine": {"runner": "local"}}, RDBMS)


def test_keys_a_pipeline_type_does_not_have():
    with pytest.raises(ValueError, match="has no engine"):
        normalize(
            {"pipeline": {"id": "p"}, "movements": [], "engine": "spark"},
            TRANSFORMATION,
        )
    with pytest.raises(ValueError, match="has no source"):
        normalize({"pipeline": {"id": "p"}, "movements": [], "source": {}}, REVERSE_ETL)
    with pytest.raises(ValueError, match="unknown keys connection"):
        normalize(
            {"pipeline": {"id": "p"}, "movements": [], "source": NEW_KEYS["source"]},
            YamlShape(
                movements_key="ingestion_parameters", source_keys=("type", "name")
            ),
        )
    with pytest.raises(ValueError, match="movements is required"):
        normalize({"pipeline": {"id": "p"}}, TRANSFORMATION)


def test_the_top_level_description_does_not_replace_the_pipeline_one():
    with pytest.warns(DebussyDeprecationWarning):
        config = _normalized(
            {
                **NEW_KEYS,
                "description": "top",
                "pipeline": {"id": "p", "description": "p"},
            }
        )
    assert config["pipeline"]["description"] == "p"
    assert config["description"] == "p"


def test_the_reverse_etl_load_engine():
    config = _normalized(
        {
            "pipeline": {"id": "p"},
            "movements": [],
            "engine": {"type": "spark", "write_partitions": 2},
        },
        REVERSE_ETL,
    )
    assert config["load_engine"] == "spark"
    assert config["spark_config"] == {"write_partitions": 2}
    assert config["extraction_movements"] == []


def test_the_example_loads_without_warnings(monkeypatch):
    monkeypatch.setenv("SQLITE_SAKILA_CONNECTION", '{"path": "sakila.db"}')
    with warnings.catch_warnings():
        warnings.simplefilter("error", DebussyDeprecationWarning)
        config, _ = load_yaml_pipeline(
            SQLITE / "composition_spark.yaml", ENVIRONMENT_FILE
        )
    assert config.source_type == "sqlite"
    assert config.extraction_engine == "spark"
    assert config.spark_config["runner"] == "local"
    assert config.description == config.pipeline.description
    assert [movement.name for movement in config.movements_parameters] == ["film_actor"]


def test_python_keywords():
    config = ConfigReverseEtl(
        name="n",
        pipeline=ConfigPipeline(id="p", description="d"),
        movements=[],
        environment=None,
        engine={"type": "spark", "runner": "local"},
    )
    assert config.description == "d"
    assert config.load_engine == "spark"
    assert config.spark_config == {"runner": "local"}
    with pytest.raises(TypeError, match="not both"):
        ConfigReverseEtl(
            name="n",
            pipeline=ConfigPipeline(id="p"),
            movements=[],
            extraction_movements=[],
            environment=None,
        )
    with pytest.raises(TypeError, match="has no source"):
        ConfigReverseEtl(
            name="n",
            pipeline=ConfigPipeline(id="p"),
            movements=[],
            environment=None,
            source={"type": "x"},
        )


# ---------------------------------------------------------------------------
# debussy migrate
# ---------------------------------------------------------------------------
def _migrate(text: str):
    return migrate_pipeline(Path("p.yaml"), text, None, None)


def test_migrate_moves_the_description_into_the_pipeline():
    migrated = _migrate(
        "composition_type: reverse_etl_warehouse_to_rdbms\n"
        "name: n\n"
        "description: >\n"
        "  two\n"
        "  lines\n"
        "pipeline:\n"
        "  id: n\n"
        "  schedule: null\n"
        "load_engine: pandas\n"
        "extraction_movements: []\n"
    )
    assert migrated.new == (
        "composition_type: reverse_etl_warehouse_to_rdbms\n"
        "name: n\n"
        "pipeline:\n"
        "  id: n\n"
        "  description: >\n"
        "    two\n"
        "    lines\n"
        "  schedule: null\n"
        "engine: pandas\n"
        "movements: []\n"
    )
    assert migrated.manual == []


def test_migrate_inline_spark_config():
    empty = _migrate(
        "composition_type: rdbms_ingestion\n"
        "pipeline:\n  id: n\n"
        "spark_config: {}  # defaults\n"
        "extraction_engine: spark\n"
    )
    assert "engine: spark  # defaults\n" in empty.new
    assert "extraction_engine" not in empty.new
    flow = _migrate(
        "composition_type: rdbms_ingestion\n"
        "pipeline:\n  id: n\n"
        "spark_config: {runner: local}\n"
    )
    assert "engine: {type: spark, runner: local}\n" in flow.new


def test_gcs_partition_schema_is_the_old_name_of_storage_partition_schema():
    from debussy.pipeline.data_ingestion.config.movement_parameters import (
        TimePartitionedDataIngestionMovementParameters as Movement,
    )

    values = {"destination_partition": "{{ ds_nodash }}"}
    with pytest.warns(DebussyDeprecationWarning, match="storage_partition_schema"):
        movement = Movement(
            name="m",
            extract_connection_id="c",
            data_partitioning={**values, "gcs_partition_schema": "x={{ ds }}"},
            raw_table_definition=None,
        )
    assert movement.data_partitioning.storage_partition_schema == "x={{ ds }}"
    with pytest.raises(ValueError, match="storage_partition_schema only"):
        Movement(
            name="m",
            extract_connection_id="c",
            data_partitioning={
                **values,
                "gcs_partition_schema": "a",
                "storage_partition_schema": "b",
            },
            raw_table_definition=None,
        )
