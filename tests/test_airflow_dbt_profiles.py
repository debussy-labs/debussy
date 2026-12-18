"""The dbt operator keeps the credentials in its profiles file private."""

import os
import stat

import pytest

pytest.importorskip("airflow")

from airflow.sdk.exceptions import AirflowException

from debussy.orchestrator.airflow.operators import dbt
from debussy.orchestrator.airflow.operators.dbt import DebussyDbtRunOperator

PROFILES = "sakila:\n  target: dev\n  outputs:\n    dev:\n      method: oauth\n"


def mode(path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


@pytest.fixture
def operator(tmp_path, monkeypatch):
    profiles = tmp_path / "project"
    profiles.mkdir()
    (profiles / "profiles.yml").write_text(PROFILES)
    monkeypatch.setattr(
        DebussyDbtRunOperator,
        "tmp_folder_template",
        str(tmp_path / "work" / "{project_name}_dbt") + "/",
    )
    return DebussyDbtRunOperator(
        task_id="dbt_run",
        project_name="sakila",
        connection_id=None,
        profiles_dir=str(profiles),
    )


def test_the_profiles_copy_is_private(operator):
    operator.update_profiles()

    copy = operator.base_path / "profiles.yml"
    assert mode(operator.base_path) == 0o700
    assert mode(copy) == 0o600
    assert copy.read_text().startswith("sakila:")


def test_a_folder_and_file_left_open_by_an_earlier_version_are_closed(operator):
    operator.base_path.mkdir(parents=True, mode=0o755)
    os.chmod(operator.base_path, 0o755)  # noqa: S103 - what an earlier version left
    copy = operator.base_path / "profiles.yml"
    copy.write_text("old")
    os.chmod(copy, 0o644)

    operator.update_profiles()

    assert mode(operator.base_path) == 0o700
    assert mode(copy) == 0o600
    assert "old" not in copy.read_text()


def test_a_linked_folder_is_refused(operator, tmp_path):
    other = tmp_path / "other"
    other.mkdir()
    operator.base_path.parent.mkdir(parents=True)
    os.symlink(other, str(operator.base_path).rstrip("/"))

    with pytest.raises(AirflowException, match="not a directory of this user"):
        operator.update_profiles()

    assert list(other.iterdir()) == []


@pytest.mark.parametrize("fails", [False, True])
def test_the_copy_is_removed_when_dbt_ends(operator, monkeypatch, fails):
    seen = []

    def run(self, context):
        seen.append((operator.base_path / "profiles.yml").exists())
        if fails:
            raise AirflowException("dbt command failed")

    monkeypatch.setattr(dbt.DbtRunOperator, "execute", run)

    if fails:
        with pytest.raises(AirflowException, match="dbt command failed"):
            operator.execute({})
    else:
        operator.execute({})

    assert seen == [True]
    assert not (operator.base_path / "profiles.yml").exists()


def test_the_operator_selects_with_select_and_refuses_removed_flags():
    operator = DebussyDbtRunOperator(
        task_id="dbt_run", project_name="sakila", connection_id=None, models="a"
    )
    assert operator.dbt_command() == ["dbt", "run", "--select", "a"]

    operator.data = True
    with pytest.raises(ValueError, match="dbt 1.0 removed"):
        operator.dbt_command()


@pytest.mark.parametrize(
    ("extra", "expected"),
    [
        (
            {"keyfile_dict": '{"private_key": "k"}'},
            {"method": "service-account-json", "keyfile_json": {"private_key": "k"}},
        ),
        (
            {"key_path": "/keys/sa.json"},
            {"method": "service-account", "keyfile": "/keys/sa.json"},
        ),
        ({"project": "p"}, {"method": "oauth"}),
    ],
)
def test_bigquery_targets_get_the_connection_credentials(monkeypatch, extra, expected):
    class Connection:
        extra_dejson = extra

    monkeypatch.setattr(dbt.BaseHook, "get_connection", lambda conn_id: Connection)
    operator = DebussyDbtRunOperator(
        task_id="dbt_run", project_name="sakila", connection_id="google_cloud_debussy"
    )
    content = {
        "wh": {
            "outputs": {"dev": {"type": "bigquery", "method": "service-account-json"}}
        }
    }

    operator.fill_bigquery_credentials(content)

    assert content["wh"]["outputs"]["dev"] == {"type": "bigquery", **expected}
