"""The profiles file of a local dbt run: the targets the providers fill, and the
private copy."""

import json
import os
import stat

import pytest
import yaml

from debussy.core.local import WINDOWS
from debussy.engine.dbt import profiles
from debussy.provider.cloud.gcp.bigquery.dbt_profile import local_target as bigquery
from debussy.provider.cloud.nocloud.duckdb.dbt_profile import local_target as duckdb

SERVICE_ACCOUNT = {
    "type": "bigquery",
    "method": "service-account-json",
    "project": "p",
    "dataset": "d",
    "keyfile_json": {"private_key": "x"},
}


@pytest.fixture(autouse=True)
def clean_env(monkeypatch, tmp_path):
    for name in (
        "DEBUSSY__GCP__WH",
        "GOOGLE_CLOUD_PROJECT",
        "DEBUSSY__NOCLOUD__WAREHOUSE",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DEBUSSY__LOCAL__HOME", str(tmp_path / "home"))


def test_a_bigquery_key_file_becomes_a_service_account_target(monkeypatch, tmp_path):
    key = tmp_path / "key.json"
    monkeypatch.setenv("DEBUSSY__GCP__WH", json.dumps({"key_path": str(key)}))

    assert bigquery(dict(SERVICE_ACCOUNT), "wh") == {
        "type": "bigquery",
        "method": "service-account",
        "keyfile": str(key),
        "project": "p",
        "dataset": "d",
    }


def test_without_a_key_file_bigquery_uses_application_default_credentials(
    monkeypatch,
):
    monkeypatch.setenv("DEBUSSY__GCP__WH", '{"project": "from-env"}')
    target = {**SERVICE_ACCOUNT}
    del target["project"]

    filled = bigquery(target, "wh")

    assert filled["method"] == "oauth"
    assert "keyfile_json" not in filled
    assert filled["project"] == "from-env"


def test_a_bigquery_target_with_nothing_to_fill_is_left_alone():
    target = {"type": "bigquery", "method": "oauth", "project": "p"}
    assert bigquery(target, None) is None


def test_duckdb_gets_the_warehouse_file(monkeypatch, tmp_path):
    monkeypatch.setenv("DEBUSSY__NOCLOUD__WAREHOUSE", str(tmp_path / "w.duckdb"))
    assert duckdb({"type": "duckdb"}, None) == {
        "type": "duckdb",
        "path": str(tmp_path / "w.duckdb"),
    }
    assert duckdb({"type": "duckdb", "path": "mine.duckdb"}, None) is None


def test_duckdb_defaults_to_the_local_home(tmp_path):
    filled = duckdb({"type": "duckdb"}, None)
    assert filled["path"] == str(tmp_path / "home" / "data" / "warehouse.duckdb")


def write_profiles(folder, content):
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "profiles.yml").write_text(yaml.safe_dump(content))
    return str(folder)


def test_a_filled_profile_is_a_private_copy(tmp_path, monkeypatch):
    monkeypatch.setenv("DEBUSSY__NOCLOUD__WAREHOUSE", str(tmp_path / "w.duckdb"))
    source = write_profiles(
        tmp_path / "project",
        {
            "config": {"use_colors": False},
            "wh": {"target": "dev", "outputs": {"dev": {"type": "duckdb"}}},
        },
    )
    work = tmp_path / "work"

    folder, copy = profiles.local_profiles(source, work, None)

    assert folder == str(work)
    assert copy == work / "profiles.yml"
    if not WINDOWS:  # no such modes there
        assert stat.S_IMODE(work.stat().st_mode) == 0o700
        assert stat.S_IMODE(copy.stat().st_mode) == 0o600
    content = yaml.safe_load(copy.read_text())
    assert content["wh"]["outputs"]["dev"]["path"] == str(tmp_path / "w.duckdb")
    assert content["config"] == {"use_colors": False}


def test_a_profile_with_nothing_to_fill_is_used_as_it_is(tmp_path):
    source = write_profiles(
        tmp_path / "project",
        {"wh": {"outputs": {"dev": {"type": "postgres", "host": "h"}}}},
    )

    assert profiles.local_profiles(source, tmp_path / "work", None) == (source, None)
    assert not (tmp_path / "work").exists()


def test_a_linked_folder_is_refused(tmp_path):
    other = tmp_path / "other"
    other.mkdir()
    (tmp_path / "link").symlink_to(other)

    with pytest.raises(PermissionError, match="not a directory of this user"):
        profiles.write_private(tmp_path / "link" / "profiles.yml", {})
    assert list(other.iterdir()) == []


def test_windows_has_no_owner_or_mode_to_set(tmp_path, monkeypatch):
    monkeypatch.setattr(profiles, "WINDOWS", True)
    for name in ("getuid", "fchmod", "O_NOFOLLOW"):
        monkeypatch.delattr(os, name, raising=False)
    path = tmp_path / "work" / "profiles.yml"

    profiles.write_private(path, {"name": "São Paulo"})

    assert profiles.read(path) == {"name": "São Paulo"}
