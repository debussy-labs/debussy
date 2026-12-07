"""The warehouses: which provider implements each ``warehouse.*`` contract.

``debussy.core.warehouse`` defines the actions and their params, and names no
warehouse. Each provider package declares the warehouses it implements in
``WAREHOUSES``: warehouse name -> ``"module"`` with one function per action
(``create_table``, ``update_table``, ``load``, ``query``, ``extract``; one it
cannot run raises ``NotImplementedError``). This module collects them from
``PROVIDER_PACKAGES``, and the orchestrators run the configured one
(``local_warehouse``, ``airflow_warehouse``): the local orchestrator calls its
functions, and the Airflow orchestrator builds the provider's operators
(``AIRFLOW_WAREHOUSES`` in ``debussy.provider.<x>.airflow``) or, without them,
runs the functions in the task.

To add a warehouse, for example Redshift:

1. Write ``debussy/provider/aws/redshift/warehouse.py`` with the five functions, taking
   the params of ``debussy.core.warehouse``.
2. Declare ``WAREHOUSES = {"redshift": "debussy.provider.aws.redshift.warehouse"}`` in
   ``debussy/provider/aws/__init__.py``, and add ``"debussy.provider.aws"`` to
   ``PROVIDER_PACKAGES``.
3. Optionally, on Airflow, declare ``AIRFLOW_WAREHOUSES = {"redshift":
   factory}`` in ``debussy/provider/aws/airflow.py``, building the provider's
   operators (``S3ToRedshiftOperator``...). Until then, its actions run on
   Airflow with ``DebussyActionOperator``.

A cloud-agnostic warehouse (Snowflake, Databricks, Actian...) gets a provider
package of its own, such as ``debussy/provider/snowflake``.
"""

import logging
import os
from importlib import import_module
from pathlib import Path
from types import ModuleType

from debussy.core.warehouse import DEFAULT_WAREHOUSE, configured_warehouse

log = logging.getLogger(__name__)
_warned = False

#: The provider packages that declare ``WAREHOUSES``.
PROVIDER_PACKAGES = ("debussy.provider.gcp", "debussy.provider.nocloud")


def registered() -> dict[str, str]:
    """Warehouse name -> the module that implements it."""
    warehouses: dict[str, str] = {}
    for package in PROVIDER_PACKAGES:
        warehouses.update(getattr(import_module(package), "WAREHOUSES", {}))
    return warehouses


def implementation(name: str) -> ModuleType:
    """The module that implements the warehouse ``name``."""
    warehouses = registered()
    if name not in warehouses:
        raise ValueError(
            f"Unknown warehouse {name!r}: the warehouses are {sorted(warehouses)}"
        )
    return import_module(warehouses[name])


def _choices() -> str:
    return ", ".join(sorted(registered()))


def not_configured_message() -> str:
    """The error of an Airflow DAG whose environment sets no warehouse."""
    return (
        "No warehouse configured: set the environment's warehouse to one of: "
        f"{_choices()}."
    )


def local_warehouse() -> str:
    """The warehouse of a local run: the configured one, else DuckDB, with a
    warning (once per process)."""
    name = configured_warehouse()
    if name is not None:
        return name
    use_local_defaults()
    return DEFAULT_WAREHOUSE


def use_local_defaults() -> None:
    """When no warehouse is configured, warn (once per process) that a local
    run uses the DuckDB file and, if no storage root is set, the local
    storage folder (``debussy.provider.nocloud``), and set that folder."""
    global _warned
    if configured_warehouse() is not None:
        return
    from debussy.provider import nocloud

    using = f"the local DuckDB file {nocloud.default_warehouse_path()}"
    if nocloud.storage_root() is None:
        os.environ[nocloud.STORAGE_ROOT_VARIABLE] = str(
            Path(nocloud.DEFAULT_STORAGE_ROOT).resolve()
        )
        using += f" and the storage folder {nocloud.DEFAULT_STORAGE_ROOT}"
    if not _warned:
        _warned = True
        log.warning(
            "No warehouse configured: using %s. Set the environment's warehouse "
            "to one of: %s.",
            using,
            _choices(),
        )


def airflow_warehouse() -> str:
    """The warehouse of an Airflow DAG: the configured one. Without one the
    DAG fails to build, since a DuckDB file on a worker's disk would lose the
    data."""
    name = configured_warehouse()
    if name is None:
        raise ValueError(not_configured_message())
    return name
