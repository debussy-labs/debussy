"""Secret Manager: read a secret's payload."""

from debussy.provider.cloud.gcp.credentials import connection_credentials


def read(secret_name: str, gcp_conn_id: str | None = None) -> str:
    """The payload of ``projects/<project>/secrets/<name>``.

    It is the latest version unless the name has ``/versions/<version>``.
    """
    from google.cloud import secretmanager

    creds, _ = connection_credentials(gcp_conn_id)
    if "/versions/" not in secret_name:
        secret_name = f"{secret_name}/versions/latest"
    client = secretmanager.SecretManagerServiceClient(credentials=creds)
    response = client.access_secret_version(name=secret_name)
    return response.payload.data.decode("utf-8")
