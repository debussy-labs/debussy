"""Where secrets and files are: debussy.provider.connections.secrets and storage, and the
Google Cloud credentials."""

from pathlib import Path
from types import SimpleNamespace

import pytest

from debussy.provider.cloud.gcp import credentials as gcp_credentials
from debussy.provider.cloud.gcp import secret_manager
from debussy.provider.cloud.gcp import storage as gcp_storage
from debussy.provider.connections import secrets
from debussy.provider.routing import storage


def test_read_secret_from_env_and_file(tmp_path, monkeypatch):
    monkeypatch.setenv("SOURCE", '{"host": "db"}')
    assert secrets.read_secret("env:SOURCE") == {"host": "db"}
    secret = tmp_path / "secret.json"
    secret.write_text('{"host": "file"}')
    assert secrets.read_secret(f"file:{secret}") == {"host": "file"}

    with pytest.raises(ValueError, match="MISSING is not set"):
        secrets.read_secret("env:MISSING")
    monkeypatch.setenv("SOURCE", "[1]")
    with pytest.raises(ValueError, match="must be a JSON object"):
        secrets.read_secret("env:SOURCE")
    monkeypatch.setenv("SOURCE", "host=db")
    with pytest.raises(ValueError, match="is not JSON"):
        secrets.read_secret("env:SOURCE")
    with pytest.raises(ValueError, match="Unsupported secret"):
        secrets.read_secret("vault://x")


def test_read_secret_from_secret_manager(monkeypatch):
    calls = []

    class FakeSecretManager:
        def __init__(self, credentials):
            calls.append(credentials)

        def access_secret_version(self, name):
            calls.append(name)
            return SimpleNamespace(payload=SimpleNamespace(data=b'{"user": "u"}'))

    from google.cloud import secretmanager

    monkeypatch.setattr(secretmanager, "SecretManagerServiceClient", FakeSecretManager)
    monkeypatch.setattr(
        secret_manager, "connection_credentials", lambda conn_id: ("creds", "proj")
    )

    secret = secrets.read_secret("projects/p/secrets/s", conn_id="conn")

    assert secret == {"user": "u"}
    assert calls == ["creds", "projects/p/secrets/s/versions/latest"]


def test_replace_a_local_directory(tmp_path):
    output = tmp_path / "raw/_load_flag=incr"
    output.mkdir(parents=True)
    (output / "old.parquet").write_text("stale")

    path = storage.replace_directory(f"{output}/", "part-00000.parquet", b"data")

    assert Path(path) == output / "part-00000.parquet"
    assert sorted(p.name for p in output.iterdir()) == ["part-00000.parquet"]
    assert Path(path).read_bytes() == b"data"
    assert storage.replace_directory(f"file://{output}", "x", b"") == str(output / "x")
    with pytest.raises(ValueError, match="Unsupported storage"):
        storage.replace_directory("s3://bucket/x", "x", b"")


def test_replace_a_cloud_storage_prefix(monkeypatch):
    deleted, uploaded = [], {}

    class FakeBlob:
        def __init__(self, name):
            self.name = name

        def delete(self):
            deleted.append(self.name)

        def upload_from_string(self, data, content_type):
            uploaded[self.name] = data

    class FakeBucket:
        def __init__(self, name):
            self.name = name

        def blob(self, name):
            return FakeBlob(name)

    class FakeClient:
        def __init__(self, project, credentials):
            assert (project, credentials) == ("proj", "creds")

        def bucket(self, name):
            return FakeBucket(name)

        def list_blobs(self, bucket, prefix):
            assert (bucket.name, prefix) == ("raw", "sqlite/sakila/x=1/")
            return [FakeBlob("sqlite/sakila/x=1/part-0.parquet")]

    from google.cloud import storage as cloud_storage

    monkeypatch.setattr(cloud_storage, "Client", FakeClient)
    monkeypatch.setattr(
        gcp_storage, "connection_credentials", lambda conn_id: ("creds", "proj")
    )

    path = storage.replace_directory(
        "gs://raw/sqlite/sakila/x=1", "part-00000.parquet", b"data", conn_id="conn"
    )

    assert path == "gs://raw/sqlite/sakila/x=1/part-00000.parquet"
    assert deleted == ["sqlite/sakila/x=1/part-0.parquet"]
    assert list(uploaded) == ["sqlite/sakila/x=1/part-00000.parquet"]


def test_credentials_of_an_airflow_connection_inside_an_airflow_task(monkeypatch):
    monkeypatch.setattr(
        gcp_credentials, "credentials", lambda settings: ("local", settings.project)
    )
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "env-proj")
    monkeypatch.delenv("AIRFLOW_CTX_DAG_ID", raising=False)
    assert gcp_credentials.connection_credentials("conn") == ("local", "env-proj")

    base_google = pytest.importorskip(
        "airflow.providers.google.common.hooks.base_google"
    )

    class FakeHook:
        def __init__(self, gcp_conn_id):
            self.gcp_conn_id = gcp_conn_id

        def get_credentials_and_project_id(self):
            return "airflow", self.gcp_conn_id

    monkeypatch.setattr(base_google, "GoogleBaseHook", FakeHook)
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "dag")
    assert gcp_credentials.connection_credentials("conn") == ("airflow", "conn")
    assert gcp_credentials.connection_credentials(None) == (
        "airflow",
        "google_cloud_default",
    )


def test_read_a_local_file_and_a_cloud_storage_object(tmp_path, monkeypatch):
    path = tmp_path / "data.csv"
    path.write_bytes(b"a,b\n")
    assert storage.read_file(str(path)) == b"a,b\n"
    assert storage.read_file(f"file://{path}") == b"a,b\n"
    with pytest.raises(ValueError, match="Unsupported storage"):
        storage.read_file("s3://bucket/data.csv")

    class FakeClient:
        def __init__(self, project, credentials):
            assert (project, credentials) == ("proj", "creds")

        def bucket(self, name):
            return SimpleNamespace(
                blob=lambda blob_name: SimpleNamespace(
                    download_as_bytes=lambda: f"{name}/{blob_name}".encode()
                )
            )

    from google.cloud import storage as cloud_storage

    monkeypatch.setattr(cloud_storage, "Client", FakeClient)
    monkeypatch.setattr(
        gcp_storage, "connection_credentials", lambda conn_id: ("creds", "proj")
    )
    assert storage.read_file("gs://retl/a/b.csv", conn_id="c") == b"retl/a/b.csv"
    with pytest.raises(ValueError, match="names a bucket"):
        storage.read_file("gs://retl")
