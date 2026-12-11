"""Integrations with where the data and the credentials are: one package per
cloud (``gcp``), plus ``nocloud`` for runs without any. Each needs its extra
(``pip install "debussy[gcp]"``); the code imports the client libraries only
when it uses them.

Each provider package declares what it offers, in its ``__init__``, and the
core and the orchestrators read those declarations, so they name no provider
(``tests/test_provider_registry.py`` checks it):

* ``WAREHOUSES``: warehouse name -> the module with its ``warehouse.*``
  functions (``debussy.provider.warehouses``).
* ``BUCKETS``: storage URI scheme -> the module with ``bucket_exists`` and
  ``create_bucket`` (``debussy.provider.resources``, ``debussy env``).
* ``STORAGE_SCHEMES``: provider type -> the scheme of its storage URIs
  (``ConfigEnvironment.storage_uri``); ``none`` gives the scheme used when no
  provider has storage.
* ``INIT``: provider type -> the module with its ``debussy init`` questions
  (``debussy.core.config.environment.init``).
* ``WAREHOUSE_VARIABLES``: a variable that, when set, picks a warehouse
  (``debussy.provider.warehouses.configured_warehouse``).
* ``FLAT_LAYOUT``: the provider and warehouse of the flat environment layout
  of earlier versions, declared by the provider it ran on.
* ``LOCAL_ACTIONS``: action name -> ``"module:function"`` the local
  orchestrator runs (``debussy.orchestrator.local.actions``).
* ``EXTRAS``: top-level module of a client library -> the extra that installs
  it, so a missing one is reported as ``pip install "debussy[<extra>]"``
  (``missing_extra``).
* ``AIRFLOW``: the module with the provider's Airflow side, which may declare
  ``OPERATOR_ACTIONS``, ``FACTORIES``, ``AIRFLOW_WAREHOUSES`` and ``STORAGES``
  (``debussy.orchestrator.airflow``). Only the orchestrator imports it.

Adding a provider: create ``debussy/provider/<name>/``, declare what it
offers, and add the package to ``PROVIDER_PACKAGES``.
"""

from importlib import import_module

#: Every provider package.
PROVIDER_PACKAGES = (
    "debussy.provider.gcp",
    "debussy.provider.aws",
    "debussy.provider.azure",
    "debussy.provider.sftp",
    "debussy.provider.nocloud",
    "debussy.provider.actian",
)


def declared(name: str) -> dict:
    """The ``name`` declarations of every provider package, merged."""
    merged: dict = {}
    for package in PROVIDER_PACKAGES:
        merged.update(getattr(import_module(package), name, {}))
    return merged


def airflow_modules() -> tuple[str, ...]:
    """The modules with the providers' Airflow side (``AIRFLOW``)."""
    return tuple(
        module
        for package in PROVIDER_PACKAGES
        if (module := getattr(import_module(package), "AIRFLOW", None))
    )


def missing_extra(error: BaseException) -> str | None:
    """For a ``ModuleNotFoundError`` of a client library a provider declares in
    ``EXTRAS``, a message naming the extra to install; else ``None``."""
    if not isinstance(error, ModuleNotFoundError) or not error.name:
        return None
    extra = declared("EXTRAS").get(error.name.split(".")[0])
    if extra is None:
        return None
    return f'No module named {error.name!r}: pip install "debussy[{extra}]"'
