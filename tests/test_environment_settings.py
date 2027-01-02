"""The values of an environment file, read and changed in place."""

import pytest

from debussy.application.environment import (
    change_environment,
    environment_settings,
    uses_cloud,
    write_environment,
)
from debussy.application.errors import ApplicationError
from debussy.application.new.project import create_project
from debussy.core.config.environment import ConfigEnvironment, scaffold
from debussy.interface.cli.questions import Questions

RAW = ("layers", "raw", "raw_dataset")
TEXT = """\
# Ours, do not delete.
name: "dev"   # short

platform: {type: gcp, connection_id: google, project: 'a-project', region: us-central1}
warehouse: {type: bigquery}
layers:
  transient: {landing_bucket: landing}
  raw:
    raw_dataset: raw    # the name that the team chose
    raw_vault_bucket: "${DEBUSSY_TEST_BUCKET}"
  clean: {trusted_dataset: trusted}
  enhanced: {refined_dataset: refined}
  reverse_etl:
    reverse_etl_dataset: out
    temp_dataset: temp
    reverse_etl_bucket: out
"""


@pytest.fixture
def file(tmp_path, monkeypatch):
    monkeypatch.setenv("DEBUSSY_TEST_BUCKET", "vault")
    path = tmp_path / "environment.yaml"
    path.write_bytes(TEXT.replace("\n", "\r\n").encode())  # as an editor of Windows
    return path


def test_the_settings_say_what_they_are(file):
    found = {setting.path: setting for setting in environment_settings(file)}
    assert list(found)[:2] == [("name",), ("platform", "type")]
    assert found["platform", "project"].value == "a-project"
    assert found["platform", "project"].about == "GCP project id"
    assert found["layers", "raw", "raw_vault_bucket"].value == "${DEBUSSY_TEST_BUCKET}"


def test_a_change_keeps_the_rest_of_the_file(file):
    changes = {
        ("name",): "não: #1",
        ("platform", "project"): "b, c",
        RAW: "raw_data",
        ("layers", "raw", "raw_vault_bucket"): "123",
    }
    with pytest.raises(ValueError, match="name"):
        change_environment(file, changes)
    assert file.read_bytes() == TEXT.replace("\n", "\r\n").encode()

    changes["name",] = "production"
    change_environment(file, changes)
    expected = (
        TEXT.replace('"dev"', "production")
        .replace("'a-project'", "'b, c'")
        .replace("raw_dataset: raw ", "raw_dataset: raw_data ")
        .replace('"${DEBUSSY_TEST_BUCKET}"', "'123'")
    )
    assert file.read_bytes().decode() == expected.replace("\n", "\r\n")
    assert ConfigEnvironment.load_from_file(str(file)).name == "production"


def test_the_environment_of_a_new_project_changes(tmp_path):
    answers = {"platform": "none", "airflow": "no"}
    path, *_ = create_project(tmp_path / "shop", answers, Questions(input, True))
    before = path.read_text(encoding="utf-8")
    change_environment(path, {RAW: "raw_data"})
    assert path.read_text(encoding="utf-8") == before.replace("debussy_raw", "raw_data")


def test_a_value_that_is_not_a_text_keeps_its_place(file):
    """A number is written as it is given, and cannot bring keys with it."""
    text = TEXT.replace("region: us-central1", "region: 1")
    file.write_text(text, encoding="utf-8")
    with pytest.raises(ApplicationError, match="edit it by hand"):
        change_environment(file, {("platform", "region"): "1, zone: a"})
    assert file.read_text(encoding="utf-8") == text


@pytest.mark.parametrize("text", ["a: [", "a: b: c"])
def test_a_file_that_is_not_yaml(file, text):
    file.write_text(text, encoding="utf-8")
    with pytest.raises(ApplicationError, match="not valid YAML"):
        environment_settings(file)


def test_the_values_of_a_list_have_their_positions(file):
    file.write_text("a: [x, {b: y}]\nc:\n", encoding="utf-8")
    assert [(s.path, s.value) for s in environment_settings(file)] == [
        (("a", 0), "x"),
        (("a", 1, "b"), "y"),
    ]


def test_whether_an_environment_is_in_a_cloud(tmp_path):
    path = tmp_path / "environment.yaml"
    for platform, expected in (("none", False), ("gcp", True)):
        given = {"platform": platform, "name": "dev"}
        answers = scaffold.ask_all(lambda question, default: default or "x", given)
        write_environment(path, scaffold.build_environment(answers))
        assert uses_cloud(path) is expected
    path.write_text("layers: [", encoding="utf-8")
    assert uses_cloud(path)
