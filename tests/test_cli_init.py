"""``debussy init``: a new environment file from answers and defaults."""

import io

import pytest
import yaml

from debussy import cli
from debussy.core.config.config_environment import ConfigEnvironment


def init(tmp_path, *argv, answers=()):
    replies = iter(answers)
    out = io.StringIO()
    parser_args = cli.make_parser().parse_args(["init", *argv])
    code = cli.cmd_init(parser_args, out, ask_input=lambda prompt: next(replies, ""))
    return code, out.getvalue()


def test_the_defaults_give_a_gcp_environment_that_loads(tmp_path):
    path = tmp_path / "environment.yaml"
    code, out = init(tmp_path, str(path), "--no-input", "--set", "project=acme-dev")
    assert code == 0 and "Wrote" in out
    environment = ConfigEnvironment.load_from_file(str(path))
    assert environment.project == "acme-dev"
    assert environment.warehouse.type == "bigquery"
    assert environment.raw_vault_bucket == "gs://acme-dev-debussy/raw_vault"
    assert environment.reverse_etl_dataset == "debussy_reverse_etl"
    assert environment.engines.spark is None


def test_answers_replace_the_defaults_and_feed_the_next_ones(tmp_path):
    path = tmp_path / "environment.yaml"
    answers = ["gcp", "acme", "europe-west1", "", "", "", "gs://lake", "", "", "bronze"]
    code, _ = init(tmp_path, str(path), answers=answers)
    assert code == 0
    written = yaml.safe_load(path.read_text())
    assert written["providers"]["main"]["zone"] == "europe-west1-a"
    assert written["layers"]["raw"] == {
        "raw_vault_bucket": "gs://lake/raw_vault",
        "raw_dataset": "bronze",
    }


def test_spark_adds_the_engine_section(tmp_path):
    path = tmp_path / "environment.yaml"
    init(tmp_path, str(path), "--no-input", "--set", "spark=yes")
    environment = ConfigEnvironment.load_from_file(str(path))
    assert environment.spark.artifact_bucket == "gs://my-gcp-project-debussy/artifacts"


def test_no_provider_writes_local_paths_and_duckdb(tmp_path):
    path = tmp_path / "environment.yaml"
    init(tmp_path, str(path), "--no-input", "--set", "provider=none")
    written = yaml.safe_load(path.read_text())
    assert "providers" not in written
    assert written["warehouse"] == {"type": "duckdb"}
    environment = ConfigEnvironment.load_from_file(str(path))
    assert environment.raw_vault_bucket == ".debussy/local/storage/raw_vault"


def test_an_existing_file_needs_force(tmp_path):
    path = tmp_path / "environment.yaml"
    path.write_text("keep me")
    with pytest.raises(cli.CliError, match="--force"):
        init(tmp_path, str(path), "--no-input")
    assert path.read_text() == "keep me"
    assert init(tmp_path, str(path), "--no-input", "--force")[0] == 0


@pytest.mark.parametrize(
    ("setting", "message"),
    [("color=blue", "no question color"), ("provider=aws", "not one of gcp, none")],
)
def test_bad_settings_fail_without_writing(tmp_path, setting, message):
    path = tmp_path / "environment.yaml"
    with pytest.raises((cli.CliError, ValueError), match=message):
        init(tmp_path, str(path), "--no-input", "--set", setting)
    assert not path.exists()


def test_main_reports_errors_in_one_line(tmp_path, capsys):
    path = tmp_path / "environment.yaml"
    path.write_text("x")
    assert cli.main(["init", str(path), "--no-input"]) == cli.EXIT_USAGE
    assert "--force" in capsys.readouterr().err
