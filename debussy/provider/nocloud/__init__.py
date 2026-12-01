"""No cloud: a local folder stands in for cloud storage and a DuckDB file
for the warehouse, so pipelines run on a laptop or in CI without any cloud.

Two settings, both environment variables (``debussy run --storage-root`` and
``--warehouse`` set them):

* ``DEBUSSY__NOCLOUD__STORAGE_ROOT``: a directory that stands in for Cloud
  Storage. ``gs://<bucket>/<path>`` is read and written as
  ``<root>/<bucket>/<path>`` (``local_uri``).
* ``DEBUSSY__NOCLOUD__WAREHOUSE``: a DuckDB database file that stands in for
  BigQuery (``debussy.provider.nocloud.warehouse``). The local orchestrator
  runs the ``bigquery.*`` actions against it when it is set.

This module needs no extra. The warehouse needs DuckDB, which comes with the
``nocloud`` extra: ``pip install "debussy[nocloud]"``.
"""

import os
from pathlib import Path

STORAGE_ROOT_VARIABLE = "DEBUSSY__NOCLOUD__STORAGE_ROOT"
WAREHOUSE_VARIABLE = "DEBUSSY__NOCLOUD__WAREHOUSE"


def storage_root() -> Path | None:
    """The directory that stands in for Cloud Storage, if set."""
    root = os.environ.get(STORAGE_ROOT_VARIABLE)
    return Path(os.path.expanduser(root)) if root else None


def warehouse_path() -> Path | None:
    """The DuckDB file that stands in for BigQuery, if set."""
    path = os.environ.get(WAREHOUSE_VARIABLE)
    return Path(os.path.expanduser(path)) if path else None


def local_uri(uri: str) -> str:
    """``uri`` with ``gs://`` mapped to the storage root, when one is set."""
    root = storage_root()
    if root is None or not uri.startswith("gs://"):
        return uri
    return str(root / uri[len("gs://") :])
