"""``debussy init``: a new environment file from answers and defaults."""

import io

import pytest
import yaml

from debussy.application.errors import ApplicationError
from debussy.core.config.environment import ConfigEnvironment
from debussy.interface import cli


def init(tmp_path, *argv, answers=()):
    replies = iter(answers)
    out = io.StringIO()
    parser_args = cli.make_parser().parse_args(["init", *argv])
    code = cli.cmd_init(parser_args, out, ask_input=lambda prompt: next(replies, ""))
    return code, out.getvalue()


def test_the_defaults_give_a_gcp_environment_that_loads(tmp_path):
    path = tmp_path / "environment.yaml"
    code, out = init(tmp_path, str(path), "--no-input", "--set", "project=acme-dev")
    assert code == 0
    assert "Wrote" in out
    environment = ConfigEnvironment.load_from_file(str(path))
    assert environment.name == "dev"
    assert environment.project == "acme-dev"
    assert environment.warehouse.type == "bigquery"
    assert environment.raw_vault_bucket == "gs://acme-dev-debussy/raw_vault"
    assert environment.reverse_etl_dataset == "debussy_reverse_etl"
    assert environment.engines.get("spark") is None


def test_answers_replace_the_defaults_and_feed_the_next_ones(tmp_path):
    path = tmp_path / "environment.yaml"
    answers = [
        "production",
        "gcp",
        "acme",
        "europe-west1",
        "",
        "",
        "",
        "lake",
        "",
        "",
        "bronze",
    ]
    code, _ = init(tmp_path, str(path), answers=answers)
    assert code == 0
    written = yaml.safe_load(path.read_text())
    assert next(iter(written)) == "name"
    assert written["name"] == "production"
    assert written["platform"]["zone"] == "europe-west1-a"
    assert written["layers"]["raw"] == {
        "raw_vault_bucket": "lake/raw_vault",
        "raw_dataset": "bronze",
    }


def test_spark_adds_the_engine_section(tmp_path):
    path = tmp_path / "environment.yaml"
    init(tmp_path, str(path), "--no-input", "--set", "spark=yes")
    environment = ConfigEnvironment.load_from_file(str(path))
    assert environment.engine("spark").runner == "dataproc"
    assert (
        environment.engine("spark").artifact_bucket
        == "gs://my-gcp-project-debussy/artifacts"
    )
    assert (
        environment.engine("spark").staging_bucket
        == "gs://my-gcp-project-debussy/staging"
    )


def test_spark_runner_is_one_of_the_registered_runners(tmp_path):
    path = tmp_path / "environment.yaml"
    code, _ = init(
        tmp_path,
        str(path),
        "--no-input",
        "--set",
        "spark=yes",
        "--set",
        "spark_runner=dataproc_serverless",
    )
    assert code == 0
    assert ConfigEnvironment.load_from_file(str(path)).engine("spark").runner == (
        "dataproc_serverless"
    )
    with pytest.raises(ValueError, match="spark_runner: 'emr' is not one of"):
        init(
            tmp_path,
            str(tmp_path / "other.yaml"),
            "--no-input",
            "--set",
            "spark=yes",
            "--set",
            "spark_runner=emr",
        )


def test_spark_with_no_platform_runs_locally_without_job_files(tmp_path):
    path = tmp_path / "environment.yaml"
    init(
        tmp_path,
        str(path),
        "--no-input",
        "--set",
        "platform=none",
        "--set",
        "spark=yes",
    )
    written = yaml.safe_load(path.read_text())
    assert written["engines"]["spark"] == {
        "runner": "local",
        "staging_bucket": ".debussy/local/data/storage/staging",
    }
    environment = ConfigEnvironment.load_from_file(str(path))
    assert environment.engine("spark").runner == "local"


def test_no_platform_writes_local_paths_and_duckdb(tmp_path):
    path = tmp_path / "environment.yaml"
    init(tmp_path, str(path), "--no-input", "--set", "platform=none")
    written = yaml.safe_load(path.read_text())
    assert "platform" not in written
    assert written["warehouse"] == {"type": "duckdb"}
    environment = ConfigEnvironment.load_from_file(str(path))
    assert environment.raw_vault_bucket == ".debussy/local/data/storage/raw_vault"


def test_an_existing_file_needs_force(tmp_path, capsys):
    path = tmp_path / "environment.yaml"
    path.write_text("keep me")
    assert cli.main(["init", str(path), "--no-input"]) == cli.EXIT_USAGE
    assert "exists: pass --force to overwrite it" in capsys.readouterr().err
    assert path.read_text() == "keep me"
    assert init(tmp_path, str(path), "--no-input", "--force")[0] == 0


@pytest.mark.parametrize(
    ("setting", "message"),
    [
        ("color=blue", "no question color"),
        ("platform=ibm", "platform: 'ibm' is not one"),
    ],
)
def test_bad_settings_fail_without_writing(tmp_path, setting, message):
    path = tmp_path / "environment.yaml"
    with pytest.raises((ApplicationError, ValueError), match=message):
        init(tmp_path, str(path), "--no-input", "--set", setting)
    assert not path.exists()


def test_main_reports_errors_in_one_line(tmp_path, capsys):
    path = tmp_path / "environment.yaml"
    path.write_text("x")
    assert cli.main(["init", str(path), "--no-input"]) == cli.EXIT_USAGE
    assert "--force" in capsys.readouterr().err


def test_the_platforms_come_from_their_declarations(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from debussy.core.config.environment import scaffold

    acme = SimpleNamespace(
        QUESTIONS=(scaffold.Question("account", "Account", lambda answers: "a1"),),
        WAREHOUSE="duckdb",
        ENGINES=(),
        base=lambda answers: f"acme-{answers['account']}",
        provider=lambda answers: {"type": "acme", "project": answers["account"]},
    )
    scaffolds = {"acme": acme, **scaffold.provider_scaffolds()}
    monkeypatch.setattr(scaffold, "provider_scaffolds", lambda: scaffolds)
    asked = []

    def ask(question, default):
        asked.append(question.key)
        return default

    answers = scaffold.ask_all(ask)
    assert answers["platform"] == "acme"  # the first declared is the default
    assert "project" not in asked
    assert "spark" not in asked
    environment = scaffold.build_environment(answers)
    assert environment["platform"] == {"type": "acme", "project": "a1"}
    assert environment["layers"]["raw"]["raw_vault_bucket"] == "acme-a1/raw_vault"


def test_no_platform_asks_nothing_about_a_cloud():
    from debussy.core.config.environment import scaffold

    asked = []

    def ask(question, default):
        asked.append(question.key)
        return default

    scaffold.ask_all(ask, {"platform": "none"})
    assert asked[:2] == ["name", "warehouse"]
    assert not {"project", "region", "zone", "connection_id"} & set(asked)


def test_a_warehouse_of_its_own_asks_for_its_connection(tmp_path):
    path = tmp_path / "environment.yaml"
    code, _ = init(tmp_path, str(path), "--no-input", "--set", "warehouse=actian")
    assert code == 0
    written = yaml.safe_load(path.read_text())
    assert written["warehouse"] == {
        "type": "actian",
        "connection_id": "actian_warehouse",
    }
    environment = ConfigEnvironment.load_from_file(str(path))
    assert environment.warehouse_connection_id == "actian_warehouse"
    assert environment.storage_connection_id(environment.raw_vault_bucket) == (
        "google_cloud_debussy"
    )


@pytest.mark.parametrize(
    ("platform", "bucket", "uri"),
    [
        ("aws", "bucket=lake", "s3://lake/raw_vault"),
        (
            "azure",
            "container=lake",
            "abfss://lake@mycompanydebussy.dfs.core.windows.net/raw_vault",
        ),
    ],
)
def test_aws_and_azure_platforms(tmp_path, platform, bucket, uri):
    path = tmp_path / "environment.yaml"
    code, _ = init(
        tmp_path,
        str(path),
        "--no-input",
        "--set",
        f"platform={platform}",
        "--set",
        bucket,
    )
    assert code == 0
    written = yaml.safe_load(path.read_text())
    assert written["platform"]["type"] == platform
    assert written["warehouse"]["type"] == "actian"
    environment = ConfigEnvironment.load_from_file(str(path))
    assert environment.raw_vault_bucket == uri
    with pytest.raises(ValueError, match="'bigquery' is not one of"):
        init(
            tmp_path,
            str(tmp_path / "other.yaml"),
            "--no-input",
            "--set",
            f"platform={platform}",
            "--set",
            "warehouse=bigquery",
        )
