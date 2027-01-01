"""The project root and the local home (``debussy.core.local``)."""

from pathlib import Path

import pytest

from debussy.core import local
from debussy.core.config.environment import ConfigEnvironment

ENVIRONMENT = """\
name: test
warehouse: {type: duckdb}
layers:
  raw: {raw_vault_bucket: .debussy/local/data/storage/raw_vault, raw_dataset: raw}
  clean: {trusted_dataset: trusted}
  reverse_etl:
    reverse_etl_bucket: ./lake/reverse_etl
    reverse_etl_dataset: retl
    temp_dataset: temp
"""


@pytest.fixture
def project(tmp_path, monkeypatch):
    monkeypatch.delenv(local.LOCAL_HOME_VARIABLE, raising=False)
    monkeypatch.delenv(local.ENVIRONMENT_FILE_VARIABLE, raising=False)
    root = tmp_path.resolve() / "shop"
    (root / "pipelines").mkdir(parents=True)
    (root / "environment.yaml").write_text(ENVIRONMENT)
    return root


def test_the_local_home_is_in_the_project_root(project, monkeypatch):
    monkeypatch.chdir(project / "pipelines")
    assert local.project_root() == project
    assert local.local_home() == project / ".debussy/local"
    monkeypatch.chdir(project)
    assert local.local_home() == Path(".debussy/local")


def test_the_environment_file_variable_names_the_project(
    project, tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    assert local.project_root() is None
    assert local.local_home() == Path(".debussy/local")
    monkeypatch.setenv(
        local.ENVIRONMENT_FILE_VARIABLE, str(project / "environment.yaml")
    )
    assert local.local_home() == project / ".debussy/local"


def test_the_variable_moves_the_local_home(project, monkeypatch):
    monkeypatch.chdir(project / "pipelines")
    monkeypatch.setenv(local.LOCAL_HOME_VARIABLE, "elsewhere")
    assert local.local_home() == Path("elsewhere")


def test_the_buckets_with_no_cloud_are_in_the_local_home(project, monkeypatch):
    monkeypatch.chdir(project / "pipelines")
    environment = ConfigEnvironment.load_from_file(str(project / "environment.yaml"))
    storage = ".debussy/local/data/storage"
    assert environment.raw_vault_bucket == (project / storage / "raw_vault").as_posix()
    # Any other relative path is as written.
    assert environment.reverse_etl_bucket == "./lake/reverse_etl"


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("C:/lake/ts=10:30", "C:/lake/ts=10%3A30"),
        ("C:\\lake\\ts=10:30", "C:\\lake\\ts=10%3A30"),
        ("file:///C:/lake/ts=10:30", "C:/lake/ts=10%3A30"),
        ("lake/ts=10:30", "lake/ts=10%3A30"),
        ("/lake/a", "/lake/a"),
    ],
)
def test_a_path_on_windows_has_no_colon_after_the_drive(monkeypatch, path, expected):
    monkeypatch.setattr(local, "WINDOWS", True)
    assert local.system_path(path) == expected


def test_a_path_on_linux_and_macos_is_as_it_is(monkeypatch):
    monkeypatch.setattr(local, "WINDOWS", False)
    assert local.system_path("file:///lake/ts=10:30") == "/lake/ts=10:30"


@pytest.mark.parametrize("bucket", ["C:/lake/raw/", "C:\\lake\\raw"])
def test_a_bucket_can_be_a_folder_of_a_windows_drive(project, bucket):
    environment = ConfigEnvironment.load_from_file(str(project / "environment.yaml"))
    assert environment.storage_uri(bucket) == "C:/lake/raw"
