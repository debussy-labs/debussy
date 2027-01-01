"""``debussy env check`` and ``debussy env create``, and the environment file
the CLI picks (``--env``, ``$DEBUSSY_ENVIRONMENT_FILE``, the nearest file)."""

import io
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from debussy.application.environment import environment_file_given
from debussy.interface import cli
from debussy.routing import resources

# A fake provider: buckets and schemas in memory.
BUCKETS: set[str] = set()
SCHEMAS: set[str] = set()
CALLS: list[tuple] = []


def bucket_exists(bucket, connection_id=None):
    return bucket in BUCKETS


def create_bucket(bucket, connection_id=None, location=None, project=None):
    CALLS.append(("bucket", bucket, connection_id, location, project))
    BUCKETS.add(bucket)


def _schema_exists(catalog, schema, connection_id=None, location=None):
    return f"{catalog}.{schema}" in SCHEMAS


def _create_schema(catalog, schema, connection_id=None, location=None):
    CALLS.append(("schema", catalog, schema, connection_id, location))
    SCHEMAS.add(f"{catalog}.{schema}")


GCP_ENV = """\
name: test
platform: {type: gcp, connection_id: conn, project: proj, region: europe-west1}
warehouse: {type: bigquery}
layers:
  transient: {landing_bucket: lake/landing}
  raw: {raw_vault_bucket: lake/raw_vault, raw_dataset: raw}
  clean: {trusted_dataset: trusted}
  reverse_etl: {reverse_etl_dataset: retl, temp_dataset: temp, reverse_etl_bucket: out}
"""


@pytest.fixture
def fake_gcp(monkeypatch, tmp_path):
    BUCKETS.clear()
    SCHEMAS.clear()
    CALLS.clear()
    monkeypatch.delenv("DEBUSSY__NOCLOUD__WAREHOUSE", raising=False)
    monkeypatch.delenv("DEBUSSY__NOCLOUD__STORAGE_ROOT", raising=False)
    monkeypatch.setattr(resources, "declared", lambda name: {"gs": __name__})
    fake_warehouse = SimpleNamespace(
        schema_exists=_schema_exists, create_schema=_create_schema
    )
    monkeypatch.setattr(
        resources.warehouses, "implementation", lambda name: fake_warehouse
    )
    path = tmp_path / "environment.yaml"
    path.write_text(GCP_ENV)
    monkeypatch.chdir(tmp_path)
    return path


def env(*argv, answer="", **kwargs):
    out = io.StringIO()
    args = cli.make_parser().parse_args(["env", *argv])
    code = cli.cmd_env(args, out, ask_input=lambda prompt: answer)
    return code, out.getvalue()


def test_check_lists_each_bucket_once_with_its_keys(fake_gcp):
    BUCKETS.add("lake")
    SCHEMAS.add("proj.raw")
    code, out = env("check")
    assert code == cli.EXIT_FAILED
    assert f"Environment: test ({fake_gcp.resolve()})" in out
    assert "ok       bucket  gs://lake  (landing_bucket, raw_vault_bucket)" in out
    assert "missing  bucket  gs://out  (reverse_etl_bucket)" in out
    assert "ok       schema  proj.raw  (raw_dataset)" in out
    assert "missing  schema  proj.trusted  (trusted_dataset)" in out
    assert "4 missing: debussy env create creates them." in out


def test_check_json(fake_gcp):
    BUCKETS.add("lake")
    code, out = env("check", "--json")
    assert code == cli.EXIT_FAILED
    result = json.loads(out)
    assert result["ok"] is False
    assert result["environment"] == str(fake_gcp.resolve())
    assert result["name"] == "test"
    assert result["resources"][:2] == [
        {
            "state": "ok",
            "kind": "bucket",
            "name": "gs://lake",
            "keys": ["landing_bucket", "raw_vault_bucket"],
            "error": None,
        },
        {
            "state": "missing",
            "kind": "bucket",
            "name": "gs://out",
            "keys": ["reverse_etl_bucket"],
            "error": None,
        },
    ]
    env("create", "--yes")
    code, out = env("check", "--json")
    assert (code, json.loads(out)["ok"]) == (cli.EXIT_OK, True)


def test_create_asks_and_creates_only_what_is_missing(fake_gcp):
    BUCKETS.add("lake")
    code, out = env("create", answer="n")
    assert code == cli.EXIT_FAILED
    assert "Nothing created" in out
    assert not CALLS

    code, out = env("create", answer="y")
    assert code == cli.EXIT_OK
    assert ("bucket", "out", "conn", "europe-west1", "proj") in CALLS
    assert ("schema", "proj", "temp", "conn", "europe-west1") in CALLS
    assert not any(call[1] == "lake" for call in CALLS)
    assert env("check")[0] == cli.EXIT_OK
    assert "Nothing to create" in env("create", "--yes")[1]


def test_create_creates_nothing_when_the_input_ends(fake_gcp):
    def ended(prompt):
        raise EOFError

    out = io.StringIO()
    args = cli.make_parser().parse_args(["env", "create"])
    assert cli.cmd_env(args, out, ask_input=ended) == cli.EXIT_FAILED
    assert "Nothing created." in out.getvalue()
    assert not BUCKETS


def test_a_check_that_fails_is_unknown_not_missing(fake_gcp, monkeypatch):
    def denied(bucket, connection_id=None):
        raise PermissionError("403 storage.buckets.get denied. Long details")

    monkeypatch.setattr(sys.modules[__name__], "bucket_exists", denied)
    code, out = env("check")
    assert code == cli.EXIT_FAILED
    assert "unknown  bucket  gs://lake" in out
    assert "PermissionError: 403 storage.buckets.get denied" in out
    assert "Long details" not in out
    code, out = env("check", "--json")
    assert code == cli.EXIT_FAILED
    bucket = json.loads(out)["resources"][0]
    assert bucket["state"] == "unknown"
    assert bucket["error"] == "PermissionError: 403 storage.buckets.get denied"


def test_a_schema_the_warehouse_cannot_create_says_so(fake_gcp, monkeypatch):
    BUCKETS.update({"lake", "out"})
    only_checks = SimpleNamespace(schema_exists=_schema_exists)
    monkeypatch.setattr(
        resources.warehouses, "implementation", lambda name: only_checks
    )
    code, out = env("create", "--yes")
    assert code == cli.EXIT_FAILED
    assert "failed   schema  proj.raw: Debussy cannot create it" in out
    assert "TypeError" not in out


def test_local_paths_are_folders(tmp_path, monkeypatch):
    pytest.importorskip("duckdb")
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("DEBUSSY__NOCLOUD__WAREHOUSE", raising=False)
    monkeypatch.delenv("DEBUSSY__NOCLOUD__STORAGE_ROOT", raising=False)
    cli.main(
        ["init", "--no-input", "--set", "platform=none", "--set", f"base={tmp_path}/s"]
    )
    code, out = env("check")
    assert code == cli.EXIT_FAILED
    assert f"missing  folder  {tmp_path / 's' / 'raw_vault'}" in out
    assert "missing  schema  debussy_raw  (raw_dataset)" in out
    assert not (tmp_path / ".debussy").exists()  # checking creates no DuckDB file
    assert env("create", "--yes")[0] == cli.EXIT_OK
    assert (tmp_path / "s" / "raw_vault").is_dir()
    assert env("check")[0] == cli.EXIT_OK


def test_the_environment_file_variable(tmp_path_factory, monkeypatch, fake_gcp, capsys):
    monkeypatch.chdir(tmp_path_factory.mktemp("no_environment_here"))
    assert cli.main(["env", "check"]) == cli.EXIT_USAGE
    assert (
        "in this folder or its parents; pass --env or set DEBUSSY_ENVIRONMENT_FILE"
        in capsys.readouterr().err
    )
    monkeypatch.setenv("DEBUSSY_ENVIRONMENT_FILE", str(fake_gcp))
    assert f"Environment: test ({fake_gcp.resolve()})" in env("check")[1]
    assert environment_file_given(None) == fake_gcp
    assert environment_file_given("x.yaml").name == "x.yaml"  # --env wins


def test_validate_reads_the_environment_file_variable(monkeypatch, capsys):
    # The variable wins over examples/environment.yaml next to the pipeline.
    missing = Path("nonexistent", "environment.yaml")
    monkeypatch.setenv("DEBUSSY_ENVIRONMENT_FILE", str(missing))
    pipeline = "examples/data_ingestion/sqlite_sakila_ingestion/composition.yaml"
    assert cli.main(["validate", pipeline]) == cli.EXIT_USAGE
    assert missing.parent.name in capsys.readouterr().err


# Files and lifecycle rules of the fake provider.
OBJECTS: dict[str, bytes] = {}
EXPIRY: dict[tuple, int] = {}


def object_exists(uri, connection_id=None):
    return uri in OBJECTS


def upload(uri, data, gcp_conn_id=None):
    OBJECTS[uri] = data
    return uri


def expiry_days(bucket, prefix, suffix, connection_id=None):
    return EXPIRY.get((bucket, prefix, suffix))


def set_expiry(bucket, prefix, suffix, days, connection_id=None):
    CALLS.append(("expiry", bucket, prefix, suffix, days, connection_id))
    EXPIRY[(bucket, prefix, suffix)] = days


SPARK = """\
engines:
  spark: {staging_bucket: proj-debussy/staging, artifact_bucket: proj-debussy/artifacts}
"""


def test_spark_files_folder_and_lifecycle_rule(fake_gcp):
    from debussy import __version__

    OBJECTS.clear()
    EXPIRY.clear()
    fake_gcp.write_text(GCP_ENV + SPARK)
    BUCKETS.update({"lake", "out", "proj-debussy"})
    SCHEMAS.update(f"proj.{s}" for s in ("raw", "trusted", "retl", "temp"))
    job = f"gs://proj-debussy/artifacts/debussy/{__version__}/spark/rdbms_to_storage.py"
    rule = "gs://proj-debussy deletes staging/debussy/credentials/*.json after 1 day"
    code, out = env("check")
    assert code == cli.EXIT_FAILED
    assert f"missing  file    {job}  (artifact_bucket)" in out
    assert (
        "missing  file    gs://proj-debussy/staging/debussy/credentials/"
        "  (staging_bucket)" in out
    )
    assert f"missing  rule    {rule}  (staging_bucket)" in out

    EXPIRY[("proj-debussy", "staging/debussy/credentials/", ".json")] = 7
    assert f"missing  rule    {rule}" in env("check")[1]  # another age

    assert env("create", "--yes")[0] == cli.EXIT_OK
    assert OBJECTS[job].startswith(b'"""Extract a relational database query')
    assert OBJECTS["gs://proj-debussy/staging/debussy/credentials/"] == b""
    assert (
        "expiry",
        "proj-debussy",
        "staging/debussy/credentials/",
        ".json",
        1,
        "conn",
    ) in CALLS
    assert env("check")[0] == cli.EXIT_OK


def test_the_local_spark_runner_needs_no_job_files(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("DEBUSSY__NOCLOUD__STORAGE_ROOT", raising=False)
    monkeypatch.setenv("DEBUSSY__NOCLOUD__WAREHOUSE", str(tmp_path / "dw.duckdb"))
    (tmp_path / "environment.yaml").write_text(
        f"""\
name: test
warehouse: {{type: duckdb}}
layers:
  raw: {{raw_vault_bucket: {tmp_path}/s/raw_vault, raw_dataset: raw}}
  clean: {{trusted_dataset: trusted}}
  reverse_etl: {{reverse_etl_dataset: retl, temp_dataset: temp, reverse_etl_bucket: {tmp_path}/s/out}}
engines:
  spark: {{staging_bucket: {tmp_path}/s/staging, artifact_bucket: {tmp_path}/s/artifacts}}
"""
    )
    from debussy.core.config.environment import ConfigEnvironment

    environment = ConfigEnvironment.load_from_file(str(tmp_path / "environment.yaml"))
    assert environment.engine("spark").runner == "local"
    found = resources.spark_resources(environment)
    assert [(r.kind, r.name) for r in found] == [
        ("folder", str(tmp_path / "s/staging/debussy/credentials"))
    ]
