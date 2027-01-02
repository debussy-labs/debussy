"""The warehouses: which provider implements each ``warehouse.*`` contract.

``debussy.core.contracts.actions.warehouse`` defines the actions and their params, and names no
warehouse. Each provider package declares the warehouses it implements in
``WAREHOUSES``: warehouse name -> ``"module"`` with one function per action
(``create_table``, ``update_table``, ``load``, ``query``, ``extract``; one it
cannot run raises ``NotImplementedError``), plus, optionally,
``column_type`` (the warehouse's type of an ISO SQL column, a ``ValueError`` when it has
none: ``check_columns`` calls it before a run), ``describe`` (the columns of a query, with ISO
types, for a pipeline that reads from the warehouse), ``tables(catalog, schemas,
connection_id)`` (at least the tables of ``schemas``, as a query names them),
``columns(tables, connection_id)`` (each of these ``tables`` -> the names and the types of
its columns) and
``read(query, limit, connection_id)`` (the first rows, as ``Rows``, of a query that can
only read) for ``debussy.application.browser``, and ``schema_exists`` and
``create_schema`` for ``debussy env check`` and
``debussy env create`` (``debussy.routing.resources``). This module collects them
(``debussy.registry.providers.declared``), and the orchestrators run the configured one
(``local_warehouse``, ``airflow_warehouse``): the local orchestrator calls its
functions, and the Airflow orchestrator builds the provider's operators
(``AIRFLOW_WAREHOUSES`` in ``debussy.orchestrator.airflow.integrations``) or, without them,
runs the functions in the task.

To add a warehouse, for example Redshift:

1. Write ``src/debussy/provider/cloud/aws/redshift/warehouse.py`` with the five functions, taking
   the params of ``debussy.core.contracts.actions.warehouse``.
2. Declare ``WAREHOUSES = {"redshift": "debussy.provider.cloud.aws.redshift.warehouse"}`` in
   ``src/debussy/provider/cloud/aws/__init__.py`` (the package is already in
   the entry points ``debussy.providers``).
3. Optionally, on Airflow, declare ``AIRFLOW_WAREHOUSES = {"redshift":
   factory}`` in ``src/debussy/orchestrator/airflow/integrations/aws.py``, building the provider's
   operators (``S3ToRedshiftOperator``...). Until then, its actions run on
   Airflow with ``DebussyActionOperator``.

A cloud-agnostic warehouse (Snowflake, Databricks, Actian...) gets a provider
package of its own, such as ``src/debussy/provider/snowflake``, added to
the entry points ``debussy.providers``.
"""

import logging
import os
from collections.abc import Mapping
from importlib import import_module
from types import ModuleType

from debussy.core.contracts import types
from debussy.core.contracts.actions import warehouse as contract
from debussy.registry.providers import declared, local

log = logging.getLogger(__name__)
_warned = False


def registered() -> dict[str, str]:
    """Warehouse name -> the module that implements it."""
    return declared("WAREHOUSES")


def implementation(name: str) -> ModuleType:
    """The module that implements the warehouse ``name``."""
    warehouses = registered()
    if name not in warehouses:
        raise ValueError(
            f"Unknown warehouse {name!r}: the warehouses are {sorted(warehouses)}"
        )
    return import_module(warehouses[name])


def check_columns(name: str, params: Mapping) -> None:
    """Check that the warehouse ``name`` has a type for each column of an action.

    ``params`` are the action's. Raises ``ValueError`` naming the first column it cannot
    hold.
    """
    column_type = getattr(implementation(name), "column_type", None)
    columns = types.iso_columns(params.get("columns"), params.get("type_system"))
    if column_type is not None:
        for column in columns or []:
            column_type(column)


def configured_warehouse() -> str | None:
    """The configured warehouse.

    It is the one a provider setting picks (the providers' ``WAREHOUSE_VARIABLES``, such
    as ``debussy run --warehouse`` setting the DuckDB file), else the environment's,
    else ``None``.
    """
    for variable, name in declared("WAREHOUSE_VARIABLES").items():
        if os.environ.get(variable):
            return name
    return contract.configured_warehouse()


def _choices() -> str:
    return ", ".join(sorted(registered()))


def not_configured_message() -> str:
    """The error of an Airflow DAG whose environment sets no warehouse."""
    return (
        "No warehouse configured: set the environment's warehouse to one of: "
        f"{_choices()}."
    )


def local_warehouse() -> str:
    """The warehouse of a local run: the configured one, else DuckDB.

    The DuckDB fallback comes with a warning (once per process).
    """
    name = configured_warehouse()
    if name is not None:
        return name
    use_local_defaults()
    return local().LOCAL_WAREHOUSE


def use_local_defaults() -> None:
    """When no warehouse is configured, warn that a local run uses the DuckDB file.

    The warning is once per process. If no storage root is set, it also says the run
    uses the local storage folder (``debussy.registry.providers.local()``), and sets that folder.
    """
    global _warned
    if configured_warehouse() is not None:
        return
    provider = local()
    using = (
        f"the local {provider.LOCAL_WAREHOUSE_FILE} {provider.default_warehouse_path()}"
    )
    if provider.storage_root() is None:
        os.environ[provider.STORAGE_ROOT_VARIABLE] = str(
            provider.default_storage_root().resolve()
        )
        using += f" and the storage folder {provider.default_storage_root()}"
    if not _warned:
        _warned = True
        log.warning(
            "No warehouse configured: using %s. Set the environment's warehouse "
            "to one of: %s.",
            using,
            _choices(),
        )


def airflow_warehouse() -> str:
    """The warehouse of an Airflow DAG: the configured one.

    Without one the DAG fails to build, since a DuckDB file on a worker's disk would
    lose the data.
    """
    name = configured_warehouse()
    if name is None:
        raise ValueError(not_configured_message())
    return name
