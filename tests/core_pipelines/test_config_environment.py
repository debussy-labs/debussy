"""The environment YAML (ConfigEnvironment)."""

import os
from pathlib import Path
from unittest import mock

import pytest
import yaml

from debussy.core.config.environment.environment import (
    ConfigEnvironment,
    EnvironmentConfigError,
)
from debussy.core.config.environment.migration import flat_to_layered

REPO_ROOT_ENV = str(Path(__file__).resolve().parents[2] / "examples/environment.yaml")

LAYERS = {
    "raw": {"raw_vault_bucket": "lake/raw_vault", "raw_dataset": "raw"},
    "clean": {"trusted_dataset": "trusted"},
    "reverse_etl": {
        "reverse_etl_dataset": "reverse_etl",
        "temp_dataset": "temp",
        "reverse_etl_bucket": "lake/reverse_etl",
    },
}
GCP = {
    "type": "gcp",
    "connection_id": "google_cloud_debussy",
    "project": "my-project",
    "region": "us-central1",
}
FLAT = {
    "project": "my-project",
    "region": "us-central1",
    "zone": "us-central1-a",
    "artifact_bucket": "lake-artifacts",
    "staging_bucket": "lake-staging",
    "landing_bucket": "lake-landing",
    "raw_vault_bucket": "lake/raw_vault",
    "reverse_etl_bucket": "lake/reverse_etl",
    "raw_vault_dataset": "raw_vault",
    "raw_dataset": "raw",
    "trusted_dataset": "trusted",
    "reverse_etl_dataset": "reverse_etl",
    "temp_dataset": "temp",
    "data_lakehouse_connection_id": "google_cloud_debussy",
}


@pytest.fixture(autouse=True)
def restore_environment():
    # Loading an environment exports its values as DEBUSSY__* variables.
    with mock.patch.dict(os.environ):
        yield


def test_the_example_environment_loads():
    environment = ConfigEnvironment.load_from_file(REPO_ROOT_ENV)
    assert environment.warehouse_connection_id == "google_cloud_debussy"
    assert environment.project == "my-gcp-project"
    assert environment.raw_vault_bucket == "gs://my-raw-vault-bucket"
    assert environment.refined_dataset == "debussy_refined"
    assert os.environ["DEBUSSY__WAREHOUSE_CONNECTION_ID"] == "google_cloud_debussy"
    assert os.environ["DEBUSSY__PROJECT"] == "my-gcp-project"
    assert os.environ["DEBUSSY__RAW_DATASET"] == "debussy_raw"
    assert os.environ["DEBUSSY__WAREHOUSE"] == "bigquery"


def test_a_bucket_without_a_scheme_gets_the_provider_scheme():
    environment = ConfigEnvironment.load_from_dict(
        {"providers": {"main": GCP}, "warehouse": "bigquery", "layers": LAYERS}
    )
    assert environment.raw_vault_bucket == "gs://lake/raw_vault"
    assert environment.storage_uri("s3://other/x") == "s3://other/x"
    assert environment.storage_uri("./data/lake") == "./data/lake"
    assert environment.storage_connection_id("lake/x") == "google_cloud_debussy"


def test_only_layers_is_enough_for_a_local_run():
    environment = ConfigEnvironment.load_from_dict({"layers": LAYERS})
    assert environment.warehouse is None
    assert environment.warehouse_connection_id is None
    # DuckDB ignores the catalog of table names.
    assert environment.project is None
    assert environment.catalog == "local"
    # The no-cloud provider maps gs:// under its storage root.
    assert environment.raw_vault_bucket == "gs://lake/raw_vault"
    assert environment.landing_bucket is None


def test_the_warehouse_uses_the_named_provider():
    environment = ConfigEnvironment.load_from_dict(
        {
            "providers": {"a": GCP, "b": {**GCP, "project": "other"}},
            "warehouse": {"type": "bigquery", "provider": "b"},
            "layers": {
                **LAYERS,
                "raw": {"raw_vault_bucket": "gs://lake/raw", "raw_dataset": "raw"},
                "reverse_etl": {**LAYERS["reverse_etl"], "reverse_etl_bucket": "/x"},
            },
        }
    )
    assert environment.project == "other"
    assert environment.catalog == "other"


def test_the_warehouse_catalog_wins_over_the_project():
    environment = ConfigEnvironment.load_from_dict(
        {
            "providers": {"main": GCP},
            "warehouse": {"type": "bigquery", "catalog": "analytics"},
            "layers": LAYERS,
        }
    )
    assert environment.catalog == "analytics"
    assert environment.project == "my-project"
    assert os.environ["DEBUSSY__CATALOG"] == "analytics"


def test_an_unknown_provider_name_fails():
    with pytest.raises(EnvironmentConfigError, match="No provider named 'nope'"):
        ConfigEnvironment.load_from_dict(
            {
                "providers": {"main": GCP},
                "warehouse": {"type": "bigquery", "provider": "nope"},
                "layers": LAYERS,
            }
        )


def test_unknown_and_missing_keys_fail():
    with pytest.raises(EnvironmentConfigError, match="unknown keys silver"):
        ConfigEnvironment.load_from_dict({"layers": {**LAYERS, "silver": {}}})
    with pytest.raises(EnvironmentConfigError, match="layers.clean is required"):
        ConfigEnvironment.load_from_dict(
            {"layers": {k: v for k, v in LAYERS.items() if k != "clean"}}
        )
    with pytest.raises(EnvironmentConfigError, match="layers.raw: missing raw_dataset"):
        ConfigEnvironment.load_from_dict(
            {"layers": {**LAYERS, "raw": {"raw_vault_bucket": "x"}}}
        )


def test_the_spark_engine_is_optional_until_a_pipeline_uses_it():
    environment = ConfigEnvironment.load_from_dict(
        {"providers": {"main": GCP}, "layers": LAYERS}
    )
    with pytest.raises(EnvironmentConfigError, match="uses the spark engine"):
        _ = environment.engine("spark")
    environment = ConfigEnvironment.load_from_dict(
        {
            "providers": {"main": GCP},
            "layers": LAYERS,
            "engines": {
                "spark": {"staging_bucket": "lake-staging", "artifact_bucket": "art"}
            },
        }
    )
    spark = environment.engine("spark")
    assert (spark.project, spark.region) == ("my-project", "us-central1")
    assert spark.artifact_bucket == "gs://art"
    # Buckets are exported as URIs.
    assert os.environ["DEBUSSY__STAGING_BUCKET"] == "gs://lake-staging"


def test_the_flat_layout_prints_the_new_one(tmp_path):
    path = tmp_path / "environment.yaml"
    path.write_text(yaml.safe_dump(FLAT))
    with pytest.raises(EnvironmentConfigError, match="flat layout") as error:
        ConfigEnvironment.load_from_file(str(path))
    printed = yaml.safe_load(str(error.value).split("\n\n", 1)[1])
    assert printed == flat_to_layered(FLAT)
    # What it prints loads.
    environment = ConfigEnvironment.load_from_dict(printed)
    assert environment.warehouse_connection_id == "google_cloud_debussy"
    assert environment.raw_dataset == "raw"
    assert environment.engine("spark").staging_bucket == "gs://lake-staging"


def test_flat_to_layered():
    assert flat_to_layered(FLAT) == {
        "providers": {
            "main": {
                "type": "gcp",
                "connection_id": "google_cloud_debussy",
                "project": "my-project",
                "region": "us-central1",
                "zone": "us-central1-a",
            }
        },
        "warehouse": {"type": "bigquery", "provider": "main"},
        "layers": {
            "transient": {"landing_bucket": "lake-landing"},
            "raw": {"raw_vault_bucket": "lake/raw_vault", "raw_dataset": "raw"},
            "clean": {"trusted_dataset": "trusted"},
            "reverse_etl": {
                "reverse_etl_dataset": "reverse_etl",
                "temp_dataset": "temp",
                "reverse_etl_bucket": "lake/reverse_etl",
            },
        },
        "engines": {
            "spark": {
                "provider": "main",
                "staging_bucket": "lake-staging",
                "artifact_bucket": "lake-artifacts",
            }
        },
    }


def test_engines_are_the_declared_ones():
    with pytest.raises(EnvironmentConfigError, match="unknown keys beam"):
        ConfigEnvironment.load_from_dict(
            {"layers": LAYERS, "engines": {"beam": {"runner": "x"}}}
        )


def test_an_engine_needs_its_declared_keys():
    with pytest.raises(EnvironmentConfigError, match="engines.spark: missing staging"):
        ConfigEnvironment.load_from_dict(
            {"layers": LAYERS, "engines": {"spark": {"runner": "local"}}}
        )
