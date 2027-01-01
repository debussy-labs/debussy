"""The environment YAML (ConfigEnvironment)."""

import os
from pathlib import Path
from unittest import mock

import pytest
import yaml

from debussy.core.config.environment import (
    NAME_VARIABLE,
    ConfigEnvironment,
    EnvironmentConfigError,
)
from debussy.core.config.environment.migration import (
    flat_to_layered,
    providers_to_platform,
)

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
    "raw_vault_bucket": "gs://lake/raw_vault",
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


def test_a_bucket_gets_the_platform_scheme():
    environment = ConfigEnvironment.load_from_dict(
        {"name": "test", "platform": GCP, "warehouse": "bigquery", "layers": LAYERS}
    )
    assert environment.raw_vault_bucket == "gs://lake/raw_vault"
    assert environment.storage_uri("s3://other/x") == "s3://other/x"
    assert environment.storage_uri("./data/lake") == "./data/lake"
    assert environment.storage_connection_id("lake/x") == "google_cloud_debussy"
    assert os.environ["DEBUSSY__PLATFORM"] == "gcp"


def test_a_bucket_with_a_scheme_fails():
    raw = {"raw_vault_bucket": "gs://lake/raw", "raw_dataset": "raw"}
    with pytest.raises(
        EnvironmentConfigError,
        match=r"layers.raw.raw_vault_bucket: write the bucket without a scheme "
        r"\(lake/raw\)",
    ):
        ConfigEnvironment.load_from_dict(
            {"name": "test", "platform": GCP, "layers": {**LAYERS, "raw": raw}}
        )


def test_only_layers_is_enough_for_a_local_run():
    environment = ConfigEnvironment.load_from_dict({"name": "test", "layers": LAYERS})
    assert environment.warehouse is None
    assert environment.warehouse_connection_id is None
    # DuckDB ignores the catalog of table names.
    assert environment.project is None
    assert environment.catalog == "local"
    # The no-cloud provider maps gs:// under its storage root.
    assert environment.raw_vault_bucket == "gs://lake/raw_vault"
    assert environment.landing_bucket is None


def test_other_providers_serve_their_own_uris():
    environment = ConfigEnvironment.load_from_dict(
        {
            "name": "test",
            "platform": GCP,
            "providers": {"partner": {**GCP, "connection_id": "partner_gcp"}},
            "warehouse": "bigquery",
            "layers": LAYERS,
        }
    )
    # The platform serves its own scheme; the others never hold its buckets.
    assert environment.project == "my-project"
    assert environment.storage_connection_id("gs://x/y") == "google_cloud_debussy"
    assert environment.providers["partner"].connection_id == "partner_gcp"


def test_the_warehouse_catalog_wins_over_the_project():
    environment = ConfigEnvironment.load_from_dict(
        {
            "name": "test",
            "platform": GCP,
            "warehouse": {"type": "bigquery", "catalog": "analytics"},
            "layers": LAYERS,
        }
    )
    assert environment.catalog == "analytics"
    assert environment.project == "my-project"
    assert os.environ["DEBUSSY__CATALOG"] == "analytics"


def test_a_warehouse_reads_only_the_storage_it_declares():
    with pytest.raises(EnvironmentConfigError, match="bigquery warehouse needs a"):
        ConfigEnvironment.load_from_dict(
            {"name": "test", "warehouse": "bigquery", "layers": LAYERS}
        )
    with pytest.raises(EnvironmentConfigError, match="not a platform"):
        ConfigEnvironment.load_from_dict(
            {"name": "test", "platform": {"type": "acme"}, "layers": LAYERS}
        )


def test_the_layout_of_the_pre_releases_prints_the_new_one():
    old = {
        "providers": {"main": GCP, "partner": {"type": "gcp", "project": "p"}},
        "warehouse": {"type": "bigquery", "provider": "main"},
        "layers": {
            **LAYERS,
            "raw": {"raw_vault_bucket": "gs://lake/raw", "raw_dataset": "raw"},
        },
        "engines": {"spark": {"provider": "main", "staging_bucket": "gs://st"}},
    }
    with pytest.raises(EnvironmentConfigError, match="2.0 pre-releases") as error:
        ConfigEnvironment.load_from_dict(old)
    printed = yaml.safe_load(str(error.value).split("\n\n", 1)[1])
    assert printed["name"] == GCP["project"]
    assert printed["platform"] == GCP
    assert printed["providers"] == {"partner": {"type": "gcp", "project": "p"}}
    assert printed["warehouse"] == {"type": "bigquery"}
    assert printed["layers"]["raw"]["raw_vault_bucket"] == "lake/raw"
    assert printed["engines"] == {"spark": {"staging_bucket": "st"}}
    environment = ConfigEnvironment.load_from_dict(printed)
    assert environment.raw_vault_bucket == "gs://lake/raw"
    # Only the platform's provider with a warehouse that needs a cloud.
    with pytest.raises(EnvironmentConfigError, match="2.0 pre-releases"):
        ConfigEnvironment.load_from_dict(
            {
                "name": "test",
                "providers": {"main": GCP},
                "warehouse": "bigquery",
                "layers": LAYERS,
            }
        )


def test_unknown_and_missing_keys_fail():
    with pytest.raises(EnvironmentConfigError, match="unknown keys silver"):
        ConfigEnvironment.load_from_dict(
            {"name": "test", "layers": {**LAYERS, "silver": {}}}
        )
    with pytest.raises(EnvironmentConfigError, match="layers.clean is required"):
        ConfigEnvironment.load_from_dict(
            {
                "name": "test",
                "layers": {k: v for k, v in LAYERS.items() if k != "clean"},
            }
        )
    with pytest.raises(EnvironmentConfigError, match="layers.raw: missing raw_dataset"):
        ConfigEnvironment.load_from_dict(
            {"name": "test", "layers": {**LAYERS, "raw": {"raw_vault_bucket": "x"}}}
        )


def test_the_spark_engine_is_optional_until_a_pipeline_uses_it():
    environment = ConfigEnvironment.load_from_dict(
        {"name": "test", "platform": GCP, "layers": LAYERS}
    )
    with pytest.raises(EnvironmentConfigError, match="uses the spark engine"):
        _ = environment.engine("spark")
    environment = ConfigEnvironment.load_from_dict(
        {
            "name": "test",
            "platform": GCP,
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


def test_an_environment_needs_a_name():
    with pytest.raises(EnvironmentConfigError, match="prod.yaml: name is required"):
        ConfigEnvironment.load_from_dict({"layers": LAYERS}, source="prod.yaml")
    with pytest.raises(EnvironmentConfigError, match="name is required"):
        ConfigEnvironment.load_from_dict({"name": "", "layers": LAYERS})
    for name in ("my platform", "../prod", "-dev", 2027, "prod\n"):
        with pytest.raises(EnvironmentConfigError, match="must be a text of letters"):
            ConfigEnvironment.load_from_dict({"name": name, "layers": LAYERS})


def test_pipelines_read_the_name_of_the_environment():
    environment = ConfigEnvironment.load_from_dict({"name": "eu-1", "layers": LAYERS})
    assert environment.name == "eu-1"
    assert os.environ[NAME_VARIABLE] == "eu-1"


def test_a_converted_environment_with_no_project_gets_a_default_name():
    assert flat_to_layered({"raw_dataset": "raw"})["name"] == "default"
    assert providers_to_platform({"layers": {}})["name"] == "default"
    named = providers_to_platform({"name": "dev", "providers": {"main": GCP}})
    assert named["name"] == "dev"


def test_flat_to_layered():
    assert flat_to_layered(FLAT) == {
        "name": "my-project",
        "platform": {
            "type": "gcp",
            "connection_id": "google_cloud_debussy",
            "project": "my-project",
            "region": "us-central1",
            "zone": "us-central1-a",
        },
        "warehouse": {"type": "bigquery"},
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
                "staging_bucket": "lake-staging",
                "artifact_bucket": "lake-artifacts",
            }
        },
    }


def test_engines_are_the_declared_ones():
    with pytest.raises(EnvironmentConfigError, match="unknown keys beam"):
        ConfigEnvironment.load_from_dict(
            {"name": "test", "layers": LAYERS, "engines": {"beam": {"runner": "x"}}}
        )


def test_an_engine_needs_its_declared_keys():
    with pytest.raises(EnvironmentConfigError, match="engines.spark: missing staging"):
        ConfigEnvironment.load_from_dict(
            {
                "name": "test",
                "layers": LAYERS,
                "engines": {"spark": {"runner": "local"}},
            }
        )
