"""Which credentials and region an AWS connection id uses.

In a task of an orchestrator that keeps its own connections (Airflow, type ``aws``),
``conn_id`` names one of them (``debussy.connections.orchestrated``). Elsewhere it
selects:

* ``DEBUSSY__AWS__<CONN_ID>`` (the connection id in upper case), a JSON
  object with any of ``aws_access_key_id``, ``aws_secret_access_key``,
  ``aws_session_token``, ``profile_name``, ``region_name`` and
  ``endpoint_url`` (an S3-compatible endpoint). For example
  ``DEBUSSY__AWS__AWS_DEBUSSY='{"profile_name": "data", "region_name": "us-east-1"}'``.
* Otherwise boto3's default chain: ``AWS_*`` variables, ``~/.aws``, the
  instance or task role.
"""

import json
import os
from dataclasses import dataclass

from debussy.connections.orchestrated import connection_reader

DEFAULT_CONN_ID = "aws_default"
KEYS = (
    "aws_access_key_id",
    "aws_secret_access_key",
    "aws_session_token",
    "profile_name",
    "region_name",
    "endpoint_url",
)


@dataclass(frozen=True)
class AwsSettings:
    """The settings of one connection id, from ``DEBUSSY__AWS__<CONN_ID>``."""

    aws_access_key_id: str | None = None
    aws_secret_access_key: str | None = None
    aws_session_token: str | None = None
    profile_name: str | None = None
    region_name: str | None = None
    endpoint_url: str | None = None


def variable(conn_id: str | None) -> str:
    conn_id = conn_id or DEFAULT_CONN_ID
    return "DEBUSSY__AWS__" + conn_id.upper().replace("-", "_").replace(".", "_")


def aws_settings(conn_id: str | None) -> AwsSettings:
    """The settings of ``conn_id`` from ``DEBUSSY__AWS__<CONN_ID>``."""
    name = variable(conn_id)
    raw = os.environ.get(name)
    if not raw:
        return AwsSettings()
    try:
        data = json.loads(raw)
    except ValueError:
        raise ValueError(f"{name} must be a JSON object") from None
    if not isinstance(data, dict) or set(data) - set(KEYS):
        raise ValueError(f"{name} accepts {', '.join(KEYS)}; got {sorted(data)}")
    return AwsSettings(**data)


def session(conn_id: str | None):
    """A boto3 session for ``conn_id`` and the endpoint URL to use with it.

    The endpoint URL is ``None`` for AWS itself. The session comes from the
    orchestrator's connection when it keeps them, else ``aws_settings``.
    """
    read = connection_reader("aws")
    if read:
        return read(conn_id or DEFAULT_CONN_ID)
    import boto3

    settings = aws_settings(conn_id)
    kwargs = {
        key: getattr(settings, key)
        for key in KEYS
        if key != "endpoint_url" and getattr(settings, key)
    }
    return boto3.Session(**kwargs), settings.endpoint_url


def client(conn_id: str | None, service: str = "s3"):
    """A boto3 client of ``service`` with the credentials of ``conn_id``."""
    found, endpoint_url = session(conn_id)
    return found.client(service, endpoint_url=endpoint_url)
