"""AWS: S3 storage on a fake client, credentials, Spark and the platform."""

import json
import os
from types import SimpleNamespace
from unittest import mock

import pytest

from debussy.connections import resolve_connection
from debussy.core.config.environment import ConfigEnvironment, EnvironmentConfigError
from debussy.provider.cloud.aws import credentials, spark
from debussy.provider.cloud.aws import storage as s3_storage
from debussy.routing import storage

ClientError = pytest.importorskip("botocore.exceptions").ClientError

LAYERS = {
    "raw": {"raw_vault_bucket": "lake/raw_vault", "raw_dataset": "raw"},
    "clean": {"trusted_dataset": "trusted"},
    "reverse_etl": {
        "reverse_etl_dataset": "reverse_etl",
        "temp_dataset": "temp",
        "reverse_etl_bucket": "lake/reverse_etl",
    },
}
AWS = {"type": "aws", "connection_id": "aws_debussy", "region": "eu-west-1"}


def _error(code):
    return ClientError({"Error": {"Code": code}}, "op")


class FakeS3:
    """The calls of ``debussy.provider.cloud.aws.storage``, in memory."""

    def __init__(self):
        self.objects: dict[tuple[str, str], bytes] = {}
        self.buckets: dict[str, dict] = {}
        self.rules: dict[str, list] = {}
        self.meta = SimpleNamespace(region_name="eu-west-1")

    def get_object(self, Bucket, Key):
        return {"Body": SimpleNamespace(read=lambda: self.objects[(Bucket, Key)])}

    def download_file(self, bucket, key, path):
        with open(path, "wb") as file:
            file.write(self.objects[(bucket, key)])

    def get_paginator(self, name):
        assert name == "list_objects_v2"

        def paginate(Bucket, Prefix):
            keys = sorted(k for b, k in self.objects if b == Bucket)
            yield {"Contents": [{"Key": k} for k in keys if k.startswith(Prefix)]}

        return SimpleNamespace(paginate=paginate)

    def delete_objects(self, Bucket, Delete):
        for item in Delete["Objects"]:
            del self.objects[(Bucket, item["Key"])]

    def put_object(self, Bucket, Key, Body):
        self.objects[(Bucket, Key)] = Body

    def copy(self, source, bucket, key):
        self.objects[(bucket, key)] = self.objects[(source["Bucket"], source["Key"])]

    def head_bucket(self, Bucket):
        if Bucket not in self.buckets:
            raise _error("404")

    def create_bucket(self, Bucket, **kwargs):
        self.buckets[Bucket] = kwargs

    def head_object(self, Bucket, Key):
        if (Bucket, Key) not in self.objects:
            raise _error("404")

    def get_bucket_lifecycle_configuration(self, Bucket):
        if Bucket not in self.rules:
            raise _error("NoSuchLifecycleConfiguration")
        return {"Rules": self.rules[Bucket]}

    def put_bucket_lifecycle_configuration(self, Bucket, LifecycleConfiguration):
        self.rules[Bucket] = LifecycleConfiguration["Rules"]


@pytest.fixture
def s3(monkeypatch):
    fake = FakeS3()
    connections = []

    def client(conn_id, service="s3"):
        connections.append(conn_id)
        return fake

    monkeypatch.setattr(s3_storage, "client", client)
    monkeypatch.delenv("DEBUSSY__NOCLOUD__STORAGE_ROOT", raising=False)
    fake.connections = connections
    return fake


@pytest.fixture(autouse=True)
def restore_environment():
    with mock.patch.dict(os.environ):
        yield


def test_files_through_the_storage_router(s3, tmp_path):
    uri = storage.replace_directory("s3://lake/raw/t", "part-0.parquet", b"a", "c1")
    assert uri == "s3://lake/raw/t/part-0.parquet"
    s3.objects[("lake", "raw/t/part-1.parquet")] = b"b"
    s3.objects[("lake", "raw/t/deeper/part-2.parquet")] = b"c"
    assert storage.list_files("s3://lake/raw/t/part-*.parquet") == [
        "s3://lake/raw/t/part-0.parquet",
        "s3://lake/raw/t/part-1.parquet",
    ]
    assert storage.read_file("s3://lake/raw/t/part-1.parquet") == b"b"
    storage.download_file("s3://lake/raw/t/part-0.parquet", str(tmp_path / "x"))
    assert (tmp_path / "x").read_bytes() == b"a"
    # Replacing the folder drops what was under it.
    storage.replace_directory("s3://lake/raw/t", "new.parquet", b"n")
    assert sorted(k for _, k in s3.objects) == ["raw/t/new.parquet"]
    storage.write_file("s3://lake/x/y.json", b"{}")
    storage.delete_directory("s3://lake/x")
    assert ("lake", "x/y.json") not in s3.objects
    with pytest.raises(ValueError, match="whole bucket"):
        storage.delete_directory("s3://lake")
    assert s3.connections[0] == "c1"


def test_buckets_objects_and_the_expiry_rule(s3):
    assert not s3_storage.bucket_exists("lake")
    assert s3_storage.create_bucket("lake", location="eu-west-1") == "s3://lake"
    assert s3.buckets["lake"] == {
        "CreateBucketConfiguration": {"LocationConstraint": "eu-west-1"}
    }
    s3_storage.create_bucket("east", location="us-east-1")
    assert s3.buckets["east"] == {}
    assert s3_storage.bucket_exists("lake")
    assert not s3_storage.object_exists("s3://lake/staging/")
    s3_storage.upload("s3://lake/staging/", b"")
    assert s3_storage.object_exists("s3://lake/staging/")
    prefix = "staging/debussy/credentials/"
    assert s3_storage.expiry_days("lake", prefix, ".json") is None
    s3.rules["lake"] = [{"ID": "keep", "Filter": {"Prefix": "logs/"}}]
    s3_storage.set_expiry("lake", prefix, ".json", 1)
    assert s3_storage.expiry_days("lake", prefix, ".json") == 1
    s3_storage.set_expiry("lake", prefix, ".json", 2)
    assert [r["ID"] for r in s3.rules["lake"]] == ["keep", f"debussy-expire-{prefix}"]


def test_copy_to_an_s3_folder_keeps_the_file_name(s3, monkeypatch):
    s3.objects[("exports", "retl/data.csv")] = b"id\n1\n"
    result = storage.copy_file("s3://exports/retl/data.csv", "s3://partner/in/", "s3")
    assert result == "s3://partner/in/data.csv"
    assert s3.objects[("partner", "in/data.csv")] == b"id\n1\n"
    # From another storage: read with the source's connection, then uploaded.
    monkeypatch.setattr(
        storage, "read_file", lambda uri, conn_id=None: f"{uri}|{conn_id}".encode()
    )
    storage.copy_file("gs://b/x.csv", "s3://partner/in", "s3", "aws_partner", "gcp")
    assert s3.objects[("partner", "in/x.csv")] == b"gs://b/x.csv|gcp"
    assert s3.connections[-1] == "aws_partner"


def test_credentials_from_the_connection_variable(monkeypatch):
    variable = credentials.variable("aws_debussy")
    assert variable == "DEBUSSY__AWS__AWS_DEBUSSY"
    monkeypatch.setenv(variable, json.dumps({"profile_name": "x", "region_name": "r"}))
    assert credentials.aws_settings("aws_debussy").profile_name == "x"
    monkeypatch.setenv(variable, json.dumps({"password": "x"}))
    with pytest.raises(ValueError, match="accepts aws_access_key_id"):
        credentials.aws_settings("aws_debussy")
    monkeypatch.setenv(
        variable,
        json.dumps(
            {
                "aws_access_key_id": "AK",
                "aws_secret_access_key": "SK",
                "region_name": "eu-west-1",
                "endpoint_url": "http://minio:9000",
            }
        ),
    )
    session, endpoint = credentials.session("aws_debussy")
    assert endpoint == "http://minio:9000"
    assert session.region_name == "eu-west-1"
    assert session.get_credentials().access_key == "AK"


ARN = "arn:aws:secretsmanager:eu-west-1:123456789012:secret:mysql-AbCdEf"


@pytest.mark.parametrize("name", ["debussy/mysql_dev", ARN])
@pytest.mark.parametrize(
    "value",
    [{"SecretString": '{"user": "u"}'}, {"SecretBinary": b'{"user": "u"}'}],
    ids=["text", "binary"],
)
def test_a_connection_kept_in_secrets_manager(monkeypatch, name, value):
    calls = []

    def call(client, operation, params):
        calls.append((client.meta.endpoint_url, operation, params))
        return value

    monkeypatch.setattr("botocore.client.BaseClient._make_api_call", call)
    settings = {"region_name": "eu-west-1", "endpoint_url": "http://minio:9000"}
    monkeypatch.setenv("DEBUSSY__AWS__AWS_DEBUSSY", json.dumps(settings))

    assert resolve_connection(f"aws-sm:{name}", "aws_debussy") == {"user": "u"}
    assert calls == [
        (
            "https://secretsmanager.eu-west-1.amazonaws.com",
            "GetSecretValue",
            {"SecretId": name},
        )
    ]


def test_spark_gets_hadoop_aws_and_the_credentials_off_the_command_line(
    monkeypatch,
):
    monkeypatch.setattr(spark, "hadoop_version", lambda: "3.5.0")
    monkeypatch.setenv(
        "DEBUSSY__AWS__AWS_DEBUSSY",
        json.dumps(
            {
                "aws_access_key_id": "AK",
                "aws_secret_access_key": "SK",
                "aws_session_token": "TK",
                "region_name": "eu-west-1",
            }
        ),
    )
    config = spark.local_config("aws_debussy")
    assert config["packages"] == ["org.apache.hadoop:hadoop-aws:3.5.0"]
    assert config["properties"] == {
        "spark.hadoop.fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.endpoint.region": "eu-west-1",
    }
    assert config["environment"] == {
        "AWS_ACCESS_KEY_ID": "AK",
        "AWS_SECRET_ACCESS_KEY": "SK",
        "AWS_SESSION_TOKEN": "TK",
    }


def test_an_aws_platform():
    environment = ConfigEnvironment.load_from_dict(
        {
            "name": "test",
            "platform": AWS,
            "warehouse": {"type": "actian", "connection_id": "actian_wh"},
            "layers": LAYERS,
            "engines": {"spark": {"staging_bucket": "lake/staging"}},
        }
    )
    assert environment.raw_vault_bucket == "s3://lake/raw_vault"
    assert environment.storage_connection_id(environment.raw_vault_bucket) == (
        "aws_debussy"
    )
    assert environment.engine("spark").runner == "local"
    assert os.environ["DEBUSSY__REGION"] == "eu-west-1"
    with pytest.raises(EnvironmentConfigError, match="bigquery warehouse cannot read"):
        ConfigEnvironment.load_from_dict(
            {"name": "test", "platform": AWS, "warehouse": "bigquery", "layers": LAYERS}
        )
    with pytest.raises(EnvironmentConfigError, match="runs on a gcp platform"):
        ConfigEnvironment.load_from_dict(
            {
                "name": "test",
                "platform": AWS,
                "layers": LAYERS,
                "engines": {
                    "spark": {"runner": "dataproc", "staging_bucket": "lake/staging"}
                },
            }
        ).engine("spark")


def test_an_aws_provider_next_to_a_gcp_platform():
    environment = ConfigEnvironment.load_from_dict(
        {
            "name": "test",
            "platform": {"type": "gcp", "connection_id": "gcp", "project": "p"},
            "providers": {"partner": {**AWS, "connection_id": "aws_partner"}},
            "warehouse": "bigquery",
            "layers": LAYERS,
        }
    )
    assert environment.raw_vault_bucket == "gs://lake/raw_vault"
    assert environment.storage_connection_id("s3://partner/in") == "aws_partner"


def test_the_airflow_s3_operations_use_the_hook(monkeypatch):
    from debussy.orchestrator.airflow.integrations import aws as airflow

    calls = []

    class Hook:
        def list_keys(self, bucket_name, prefix):
            calls.append(("list", bucket_name, prefix))
            keys = ["raw/t/part-0.parquet", "raw/t/part-1/x", "out/a.csv", "out/b/c"]
            return [key for key in keys if key.startswith(prefix)]

        def delete_objects(self, bucket, keys):
            calls.append(("delete", bucket, keys))

        def load_bytes(self, data, key, bucket_name, replace):
            calls.append(("load", bucket_name, key, data, replace))

    monkeypatch.setattr(airflow, "_hook", lambda conn_id: Hook())
    assert airflow.s3_list("s3://lake/raw/t/part-*.parquet", "c") == [
        "s3://lake/raw/t/part-0.parquet"
    ]
    uri = airflow.s3_replace_directory("s3://lake/out/", "f.csv", b"x", "c")
    assert uri == "s3://lake/out/f.csv"
    assert calls[-2:] == [
        ("delete", "lake", ["out/a.csv", "out/b/c"]),
        ("load", "lake", "out/f.csv", b"x", True),
    ]
    with pytest.raises(ValueError, match="whole bucket"):
        airflow.s3_delete_directory("s3://lake", "c")
    assert set(airflow.STORAGES["s3"]) >= {"read", "list", "replace_directory"}
