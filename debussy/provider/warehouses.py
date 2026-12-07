"""The warehouses: which provider implements each ``warehouse.*`` contract.

``debussy.core.warehouse`` defines the actions and their params, and names no
warehouse. Each provider package declares the warehouses it implements in
``WAREHOUSES``: warehouse name -> ``"module"`` with one function per action
(``create_table``, ``update_table``, ``load``, ``query``, ``extract``; one it
cannot run raises ``NotImplementedError``). This module collects them from
``PROVIDER_PACKAGES``, and the orchestrators run the configured one
(``debussy.core.warehouse.warehouse_type``): the local orchestrator calls its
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

from importlib import import_module
from types import ModuleType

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
