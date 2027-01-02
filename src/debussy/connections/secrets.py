"""Read a connection secret, wherever it is.

A secret URI names a JSON object:

* ``env:<VARIABLE>``: an environment variable.
* ``file:<path>``: a file.
* a secret kept by a provider, by the prefix it declares in
  ``SECRET_STORES``: ``projects/<project>/secrets/<name>`` is a Google Cloud
  Secret Manager secret (``debussy.provider.cloud.gcp``, extra ``gcp``), and
  ``aws-sm:<name>`` an AWS Secrets Manager one (``debussy.provider.cloud.aws``,
  extra ``aws``).
"""

import json
import os
from importlib import import_module
from pathlib import Path

from debussy.registry.providers import declared


def read_secret(secret_uri: str, conn_id: str | None = None) -> dict:
    """The JSON object ``secret_uri`` names.

    ``conn_id`` selects the provider's credentials, for secrets kept in a cloud.
    """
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
    stores = declared("SECRET_STORES")
    for prefix, reader in stores.items():
        if secret_uri.startswith(prefix):
            module, _, function = reader.partition(":")
            return getattr(import_module(module), function)(secret_uri, conn_id)
    kinds = ", ".join(["env:<VARIABLE>", "file:<path>", *(f"{p}..." for p in stores)])
    raise ValueError(f"Unsupported secret {secret_uri!r}: expected one of {kinds}")
