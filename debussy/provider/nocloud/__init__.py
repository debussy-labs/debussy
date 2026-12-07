"""No cloud: a local folder stands in for cloud storage and a DuckDB file
for the warehouse, so pipelines run on a laptop or in CI without any cloud.

Two settings, both environment variables (``debussy run --storage-root`` and
``--warehouse`` set them):

* ``DEBUSSY__NOCLOUD__STORAGE_ROOT``: a directory that stands in for Cloud
  Storage. ``gs://<bucket>/<path>`` is read and written as
  ``<root>/<bucket>/<path>`` (``local_uri``).
* ``DEBUSSY__NOCLOUD__WAREHOUSE``: a DuckDB database file, the warehouse
  (``debussy.provider.nocloud.duckdb.warehouse``). Setting it runs the
  ``warehouse.*`` actions on DuckDB. With ``warehouse: duckdb`` and no file
  set, or with no warehouse configured on a local run, the file is
  ``.debussy/local/warehouse.duckdb``; a local run with no warehouse also
  uses ``.debussy/local/storage`` as the storage root, unless one is set.

This module needs no extra. The warehouse needs DuckDB, which comes with the
``nocloud`` extra: ``pip install "debussy[nocloud]"``.
"""

import os
from pathlib import Path

#: The warehouses this provider implements (``debussy.provider.warehouses``).
WAREHOUSES = {"duckdb": "debussy.provider.nocloud.duckdb.warehouse"}

STORAGE_ROOT_VARIABLE = "DEBUSSY__NOCLOUD__STORAGE_ROOT"
WAREHOUSE_VARIABLE = "DEBUSSY__NOCLOUD__WAREHOUSE"


def storage_root() -> Path | None:
    """The directory that stands in for Cloud Storage, if set."""
    root = os.environ.get(STORAGE_ROOT_VARIABLE)
    return Path(os.path.expanduser(root)) if root else None


def warehouse_path() -> Path | None:
    """The DuckDB file of the warehouse, if set."""
    path = os.environ.get(WAREHOUSE_VARIABLE)
    return Path(os.path.expanduser(path)) if path else None


#: The DuckDB file of ``warehouse: duckdb`` when no file is set.
DEFAULT_WAREHOUSE = Path(".debussy/local/warehouse.duckdb")
#: The storage root of a local run with no warehouse configured
#: (``debussy.provider.warehouses.use_local_defaults``).
DEFAULT_STORAGE_ROOT = Path(".debussy/local/storage")


def default_warehouse_path() -> Path:
    """The DuckDB file used when ``DEBUSSY__NOCLOUD__WAREHOUSE`` is not set."""
    return DEFAULT_WAREHOUSE


def local_uri(uri: str) -> str:
    """``uri`` with ``gs://`` mapped to the storage root, when one is set."""
    root = storage_root()
    if root is None or not uri.startswith("gs://"):
        return uri
    return str(root / uri[len("gs://") :])
