"""Secrets Manager: read a secret's value."""

from debussy.provider.cloud.aws.credentials import session

PREFIX = "aws-sm:"


def read(secret_uri: str, conn_id: str | None = None) -> str:
    """The current value of ``aws-sm:<name>``, where the name may be an ARN."""
    # The connection's endpoint URL, when it has one, is its S3 storage's.
    found, _ = session(conn_id)
    response = found.client("secretsmanager").get_secret_value(
        SecretId=secret_uri.removeprefix(PREFIX)
    )
    if "SecretString" in response:
        return response["SecretString"]
    return response["SecretBinary"].decode("utf-8")
