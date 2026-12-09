"""storage.to_storage locally: debussy.provider.storage.copy_file."""

import pytest

from debussy.core.contracts.tasks import Capability
from debussy.pipeline.reverse_etl.motif.storage_to_storage_motif import (
    StorageToStorageMotif,
)
from debussy.provider import storage
from debussy.provider.nocloud import STORAGE_ROOT_VARIABLE
from tests.resource.workflow_for_testing import WorkflowServiceForTesting


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setenv(STORAGE_ROOT_VARIABLE, str(tmp_path / "root"))
    source = tmp_path / "root/exports/retl/data.csv"
    source.parent.mkdir(parents=True)
    source.write_bytes(b"id\n1\n")
    return tmp_path


def test_gcs_copies_under_the_storage_root(root):
    result = storage.copy_file(
        "gs://exports/retl/data.csv", "gs://partner/in/copy.csv", "gcs", "dest"
    )
    assert result == str(root / "root/partner/in/copy.csv")
    assert (root / "root/partner/in/copy.csv").read_bytes() == b"id\n1\n"


def test_gcs_copies_in_cloud_storage_with_the_destination_connection(monkeypatch):
    from debussy.provider.gcp import storage as gcs

    calls = []
    monkeypatch.setattr(
        gcs, "copy", lambda s, d, gcp_conn_id: calls.append((s, d, gcp_conn_id)) or d
    )
    storage.copy_file("gs://a/x.csv", "gs://b/y.csv", "gcs", "dest", "warehouse")
    assert calls == [("gs://a/x.csv", "gs://b/y.csv", "dest")]


def test_a_gcs_destination_must_be_a_gcs_uri(root):
    with pytest.raises(ValueError, match="gs:// URI"):
        storage.copy_file("gs://exports/retl/data.csv", str(root / "x"), "gcs")


def test_local_destinations_are_written_with_their_folders(root):
    target = root / "out/nested/file.csv"
    storage.copy_file("gs://exports/retl/data.csv", str(target), "local")
    assert target.read_bytes() == b"id\n1\n"


def test_sftp_destinations_upload_with_the_connection(root, monkeypatch):
    from debussy.provider import sftp

    monkeypatch.setenv(
        "DEBUSSY__CONNECTION__PARTNER_SFTP", '{"host": "sftp.example.com"}'
    )
    uploads = []
    monkeypatch.setattr(
        sftp,
        "upload",
        lambda settings, directory, name, data: (
            uploads.append((settings["host"], directory, name, data))
            or f"{directory}/{name}"
        ),
    )
    result = storage.copy_file(
        "gs://exports/retl/data.csv", "/upload", "sftp", "partner_sftp"
    )
    assert result == "/upload/data.csv"
    assert uploads == [("sftp.example.com", "/upload", "data.csv", b"id\n1\n")]


def test_s3_and_azure_destinations_run_on_airflow_only(root):
    with pytest.raises(ValueError, match="'s3' runs on Airflow only"):
        storage.copy_file("gs://exports/retl/data.csv", "s3://b/k", "s3")


def test_the_motif_requires_airflow_for_s3_and_azure():
    for destination_type, airflow_only in (("adls", True), ("gcs", False)):
        motif = StorageToStorageMotif(
            destination_type=destination_type,
            destination_uri="x",
            workflow_service=WorkflowServiceForTesting(),
            config=None,
        )
        motif.setup(storage_uri_prefix="gs://exports/data.csv")
        (spec,) = motif.tasks()
        required = Capability.NATIVE_OPERATOR in spec.required_capabilities
        assert required is airflow_only


def test_unknown_destination_types_are_an_error(root):
    with pytest.raises(ValueError, match="Unsupported destination_type 'ftp'"):
        storage.copy_file("gs://exports/retl/data.csv", "/x", "ftp")


class FakeSftp:
    def __init__(self):
        self.dirs, self.files = {"/"}, {}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def stat(self, path):
        if path not in self.dirs:
            raise FileNotFoundError(path)

    def mkdir(self, path):
        self.dirs.add(path)

    def putfo(self, fileobj, path):
        self.files[path] = fileobj.read()


def test_sftp_upload_creates_the_folders(monkeypatch):
    from debussy.provider import sftp

    fake = FakeSftp()

    class Client:
        closed = False

        def open_sftp(self):
            return fake

        def close(self):
            Client.closed = True

    monkeypatch.setattr(sftp, "connect", lambda settings: Client())
    path = sftp.upload({"host": "h"}, "/upload/retl", "data.csv", b"x")
    assert path == "/upload/retl/data.csv"
    assert {"/upload", "/upload/retl"} <= fake.dirs
    assert fake.files == {"/upload/retl/data.csv": b"x"}
    assert Client.closed


def test_sftp_connects_with_the_ssh_connection_settings(monkeypatch):
    paramiko = pytest.importorskip("paramiko")
    from debussy.provider import sftp

    seen = {}

    class Client:
        def set_missing_host_key_policy(self, policy):
            seen["policy"] = type(policy).__name__

        def load_system_host_keys(self):
            seen["policy"] = "system"

        def connect(self, **kwargs):
            seen.update(kwargs)

    monkeypatch.setattr(paramiko, "SSHClient", Client)
    sftp.connect(
        {
            "host": "h",
            "port": "2222",
            "user": "u",
            "password": "p",
            "no_host_key_check": "true",
        }
    )
    assert seen["policy"] == "AutoAddPolicy"
    assert (seen["hostname"], seen["port"], seen["username"]) == ("h", 2222, "u")
    sftp.connect({"host": "h"})
    assert (seen["policy"], seen["port"]) == ("system", 22)


def test_the_motif_is_a_named_action_with_plain_params():
    motif = StorageToStorageMotif(
        workflow_service=WorkflowServiceForTesting(),
        config=None,
        name="copy",
        destination_type="SFTP",
        destination_uri="/upload",
        destination_connection_id="partner_sftp",
        gcp_conn_id="warehouse",
    )
    motif.setup(storage_uri_prefix="gs://exports/{{ ds }}/data.csv")
    (spec,) = motif.tasks()
    assert spec.action == "storage.to_storage"
    assert spec.params["destination_type"] == "sftp"
    assert spec.templated == {"source_uri", "destination_uri"}
    assert Capability.NATIVE_OPERATOR not in spec.required_capabilities
    assert all(isinstance(value, str | None) for value in spec.params.values())


def test_the_motif_refuses_unknown_destination_types():
    with pytest.raises(ValueError, match="Unsupported destination_type 'ftp'"):
        StorageToStorageMotif(
            destination_type="ftp",
            destination_uri="/x",
            workflow_service=WorkflowServiceForTesting(),
            config=None,
        )


def test_the_local_orchestrator_runs_storage_to_storage():
    from debussy.orchestrator.local.actions import actions

    assert actions.resolve("storage.to_storage") is storage.copy_file


def test_the_storage_example_is_valid_locally():
    from pathlib import Path

    import inject

    from debussy.core.config.loading import load_yaml_pipeline
    from debussy.core.contracts.workflow import build_workflow
    from debussy.orchestrator.local import LocalWorkflowService, validate_plan

    repo = Path(__file__).resolve().parents[2]
    config, composition_cls = load_yaml_pipeline(
        repo / "examples/reverse_etl/bigquery_to_storage/composition.yaml",
        repo / "examples/environment.yaml",
    )
    try:
        plan = build_workflow(config, composition_cls, LocalWorkflowService())
        assert validate_plan(plan) == []
    finally:
        inject.clear()
