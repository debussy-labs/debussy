"""The environment YAML (ConfigEnvironment)."""

import os
from pathlib import Path
from unittest import mock

import pytest
import yaml

from debussy.core.config.config_environment import ConfigEnvironment

REPO_ROOT_ENV = str(Path(__file__).resolve().parents[2] / "examples/environment.yaml")


@pytest.fixture(autouse=True)
def restore_environment():
    # Loading an environment exports its values as DEBUSSY__* variables.
    with mock.patch.dict(os.environ):
        yield


def test_the_example_environment_loads():
    environment = ConfigEnvironment.load_from_file(REPO_ROOT_ENV)
    assert os.environ["DEBUSSY__WAREHOUSE_CONNECTION_ID"] == "google_cloud_debussy"
    assert environment.warehouse_connection_id == "google_cloud_debussy"


def test_the_old_lakehouse_key_names_the_new_one(tmp_path):
    with open(REPO_ROOT_ENV) as file:
        values = yaml.safe_load(file)
    values["data_lakehouse_connection_id"] = values.pop("warehouse_connection_id")
    path = tmp_path / "environment.yaml"
    path.write_text(yaml.safe_dump(values))
    with pytest.raises(
        ValueError, match="data_lakehouse_connection_id is now warehouse_connection_id"
    ):
        ConfigEnvironment.load_from_file(str(path))
