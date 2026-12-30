"""No cloud: a local folder and a DuckDB file stand in for the cloud.

The folder stands in for cloud storage and the file for the warehouse, so pipelines run
on a laptop or in CI without any cloud.

Two settings, both environment variables (``debussy run --storage-root`` and
``--warehouse`` set them):

* ``DEBUSSY__NOCLOUD__STORAGE_ROOT``: a directory that stands in for cloud
  storage. A bucket URI, ``<scheme>://<bucket>/<path>`` (``gs://``,
  ``s3://``...), is read and written as ``<root>/<bucket>/<path>``
  (``local_uri``).
* ``DEBUSSY__NOCLOUD__WAREHOUSE``: a DuckDB database file, the warehouse
  (``debussy.provider.cloud.nocloud.duckdb.warehouse``). Setting it runs the
  ``warehouse.*`` actions on DuckDB. With ``warehouse: duckdb`` and no file
  set, or with no warehouse configured on a local run, the file is
  ``data/warehouse.duckdb`` in the local home (``.debussy/local``, see
  ``debussy.core.local``); a local run with no warehouse also uses the
  local home's ``data/storage`` folder as the storage root, unless one is set.
  ``debussy run --local`` sets both to the local home.

This module needs no extra. The warehouse needs DuckDB, which comes with the
``nocloud`` extra: ``pip install "debussy[nocloud]"``.
"""

import os
from pathlib import Path

from debussy.core.local import local_data, local_storage

#: The warehouses this provider implements (``debussy.routing.warehouse``).
WAREHOUSES = {"duckdb": "debussy.provider.cloud.nocloud.duckdb.warehouse"}

#: The SQL of a new pipeline's queries (``debussy new pipeline``).
WAREHOUSE_SQL = {
    "duckdb": {
        "timestamp": "CAST('{value}' AS TIMESTAMP)",
        "now": "now()",
        "quote": '"',
    }
}

#: dbt adapter type -> the function that fills its targets of a profiles file
#: on local runs (``debussy.engine.dbt.profiles``).
DBT_PROFILES = {
    "duckdb": "debussy.provider.cloud.nocloud.duckdb.dbt_profile:local_target"
}

#: With no provider that has storage, a bucket written without a scheme is a
#: ``gs://`` URI, mapped under the storage root (``local_uri``).
STORAGE_SCHEMES = {"none": "gs"}

#: ``debussy init`` with provider ``none``: local paths and DuckDB
#: (``debussy.core.config.environment.scaffold``).
SCAFFOLD = {"none": "debussy.provider.cloud.nocloud.scaffold"}

#: The local Spark runner: ``spark-submit`` on this machine, with the job
#: files of the installed package (``packaged_files``). Needs the ``spark``
#: extra and Java (``debussy.provider.cloud.nocloud.spark``).
SPARK_RUNNERS = {
    "local": {
        "module": "debussy.provider.cloud.nocloud.spark",
        "runtime": False,
        "packaged_files": True,
    }
}

#: With no provider, Spark jobs run locally.
SPARK_DEFAULT_RUNNERS = {"none": "local"}

#: A setting that picks a warehouse: the DuckDB file (``debussy run
#: --warehouse``) picks DuckDB (``debussy.routing.warehouse``).
WAREHOUSE_VARIABLES = {"DEBUSSY__NOCLOUD__WAREHOUSE": "duckdb"}

#: The warehouse of a local run with none configured.
LOCAL_WAREHOUSE = "duckdb"
#: What the local warehouse is, for the warning of runs with no warehouse
#: configured (``debussy.routing.warehouse.use_local_defaults``).
LOCAL_WAREHOUSE_FILE = "DuckDB file"

#: Top-level module -> the extra that installs it (``debussy.registry.providers.missing_extra``).
EXTRAS = {"duckdb": "nocloud", "pyspark": "spark"}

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


def default_warehouse_path() -> Path:
    """The DuckDB file used when ``DEBUSSY__NOCLOUD__WAREHOUSE`` is not set.

    It is ``data/warehouse.duckdb`` in the local home.
    """
    return local_data() / "warehouse.duckdb"


def default_storage_root() -> Path:
    """The storage root of a local run with no warehouse configured.

    See ``debussy.routing.warehouse.use_local_defaults``. It is also the root
    of ``debussy run --local``: ``data/storage`` in the local home.
    """
    return local_storage()


def local_uri(uri: str) -> str:
    """``uri`` mapped to the storage root, when one is set and ``uri`` has a scheme.

    ``<scheme>://<bucket>/<path>`` -> ``<root>/<bucket>/<path>``.
    """
    root = storage_root()
    scheme, separator, rest = uri.partition("://")
    if root is None or not separator or not scheme:
        return uri
    return str(root / rest)
