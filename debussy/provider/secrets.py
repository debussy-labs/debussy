"""Read a connection secret, wherever it is.

A secret URI names a JSON object:

* ``env:<VARIABLE>``: an environment variable.
* ``file:<path>``: a file.
* ``projects/<project>/secrets/<name>``: a Google Cloud Secret Manager secret
  (``debussy.provider.gcp.secret_manager``, extra ``gcp``).

A provider adds its kind of secret to ``read_raw``.
"""

import json
import os
from pathlib import Path


def read_secret(secret_uri: str, conn_id: str | None = None) -> dict:
    """The JSON object ``secret_uri`` names. ``conn_id`` selects the
    provider's credentials, for secrets kept in a cloud."""
    raw = read_raw(secret_uri, conn_id)
    try:
        data = json.loads(raw)
    except ValueError:
        raise ValueError(f"Secret {secret_uri!r} is not JSON") from None
    if not isinstance(data, dict):
        raise ValueError(f"Secret {secret_uri!r} must be a JSON object")
    return data


def read_raw(secret_uri: str, conn_id: str | None = None) -> str:
    """The text ``secret_uri`` names."""
    if secret_uri.startswith("env:"):
        variable = secret_uri[len("env:") :]
        raw = os.environ.get(variable)
        if raw is None:
            raise ValueError(f"Environment variable {variable} is not set")
        return raw
    if secret_uri.startswith("file:"):
        path = Path(os.path.expanduser(secret_uri[len("file:") :]))
        return path.read_text(encoding="utf-8")
    if secret_uri.startswith("projects/"):
        from debussy.provider.gcp import secret_manager

        return secret_manager.read(secret_uri, gcp_conn_id=conn_id)
    raise ValueError(
        f"Unsupported secret {secret_uri!r}: expected env:<VARIABLE>, "
        "file:<path> or projects/<project>/secrets/<name>"
    )
