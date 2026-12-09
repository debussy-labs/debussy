"""Credentials staged for a job that runs elsewhere
(debussy.provider.staged_credentials), locally and on Airflow."""

import json
from pathlib import Path

import pytest

from debussy.provider import staged_credentials
from debussy.provider.staged_credentials import (
    RUN_ID_TEMPLATE,
    folder_uri,
    job_settings,
)

SETTINGS = {"host": "db", "port": 3306, "user": "u", "password": "p"}


def test_the_folder_is_under_the_staging_bucket():
    assert folder_uri("gs://b/staging/", "dag", "run", "film_actor") == (
        "gs://b/staging/debussy/credentials/dag/run/film_actor"
    )


def test_the_run_id_template_is_safe_in_a_path():
    from datetime import datetime

    from debussy.core.contracts.tasks import RunContext

    context = RunContext(
        logical_date=datetime(2026, 12, 8),
        run_id="scheduled__2026-12-08T00:00:00+00:00",
    )
    assert context.render(RUN_ID_TEMPLATE) == "scheduled__2026-12-08T00-00-00-00-00"


def test_job_settings_split_a_url_and_default_the_database():
    assert job_settings({"url": "mysql+pymysql://u:p@db:3306/sakila"}) == {
        "host": "db",
        "port": 3306,
        "user": "u",
        "password": "p",
        "database": "sakila",
    }
    assert job_settings({**SETTINGS, "port": None}, database="sakila") == {
        "host": "db",
        "user": "u",
        "password": "p",
        "database": "sakila",
    }
    assert job_settings({"url": "sqlite:////data/s.db"})["path"] == "/data/s.db"


@pytest.mark.parametrize("form", ["env", "file", "id"])
def test_stage_and_delete(tmp_path, monkeypatch, form):
    monkeypatch.delenv("DEBUSSY__NOCLOUD__STORAGE_ROOT", raising=False)
    secret = tmp_path / "secret.json"
    secret.write_text(json.dumps(SETTINGS))
    monkeypatch.setenv("SOURCE_SECRET", json.dumps(SETTINGS))
    monkeypatch.setenv("DEBUSSY__CONNECTION__MYSQL_DEV", json.dumps(SETTINGS))
    connection = {
        "env": "env:SOURCE_SECRET",
        "file": f"file:{secret}",
        "id": "mysql_dev",
    }
    folder = str(tmp_path / "staging/debussy/credentials/dag/run/film_actor")
    first = staged_credentials.stage(connection[form], folder, database="sakila")
    second = staged_credentials.stage(connection[form], folder, database="sakila")
    assert first != second  # a new token per try
    assert not Path(first).exists()  # the earlier try's file is replaced
    assert json.loads(Path(second).read_text()) == {**SETTINGS, "database": "sakila"}
    assert len(Path(second).stem) == 32
    staged_credentials.delete(folder)
    assert not Path(folder).exists()
    staged_credentials.delete(folder)  # nothing left: not an error


def test_staging_under_a_storage_root(tmp_path, monkeypatch):
    monkeypatch.setenv("DEBUSSY__NOCLOUD__STORAGE_ROOT", str(tmp_path))
    monkeypatch.setenv("SOURCE_SECRET", json.dumps(SETTINGS))
    uri = staged_credentials.stage("env:SOURCE_SECRET", "gs://b/staging/x")
    assert uri.startswith(str(tmp_path / "b/staging/x"))
    staged_credentials.delete("gs://b/staging/x")
    assert not (tmp_path / "b/staging/x").exists()


def test_the_airflow_operators(tmp_path, monkeypatch):
    pytest.importorskip("airflow")
    from debussy.orchestrator.airflow.operators.credentials import (
        DeleteCredentialsOperator,
        StageCredentialsOperator,
    )

    monkeypatch.setenv(
        "AIRFLOW_CONN_MYSQL_DEV",
        json.dumps(
            {
                "conn_type": "mysql",
                "host": "db",
                "port": 3306,
                "login": "u",
                "password": "p",
                "schema": "sakila",
            }
        ),
    )
    folder = str(tmp_path / "debussy/credentials/dag/run/m")
    uri = StageCredentialsOperator(
        task_id="stage_credentials", connection="mysql_dev", folder_uri=folder
    ).execute({})
    assert json.loads(Path(uri).read_text()) == {
        "type": "mysql",
        **SETTINGS,
        "database": "sakila",
    }
    monkeypatch.setenv("SOURCE_SECRET", json.dumps(SETTINGS))
    uri = StageCredentialsOperator(
        task_id="stage_credentials",
        connection="env:SOURCE_SECRET",
        folder_uri=folder,
        database="sakila",
    ).execute({})
    assert json.loads(Path(uri).read_text())["database"] == "sakila"
    DeleteCredentialsOperator(task_id="delete_credentials", folder_uri=folder).execute(
        {}
    )
    assert not Path(folder).exists()
