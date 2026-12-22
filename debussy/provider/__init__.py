"""Integrations with where the data and the credentials are.

One package per provider, grouped by kind:

* ``cloud/``: where pipelines run and keep their files (storage, credentials,
  Spark runners, the cloud's warehouse): ``gcp``, ``aws``, ``azure``, and
  ``nocloud``, this machine standing in for a cloud (environment type
  ``none``: local folders, DuckDB, local Spark).
* ``platform/``: data platforms that run on any cloud: ``actian``.
* ``transfer/``: ways to move files that are no cloud's storage: ``sftp``.

Next to them, two neutral packages that name no provider:

* ``routing/``: one router per contract, which reads the declarations below
  and calls the provider that implements it (warehouse, Spark, storage,
  ``debussy env`` resources).
* ``connections/``: a connection's settings and secrets, credentials staged
  for remote jobs, and the choice of a database driver.

Each provider needs its extra (``pip install "debussy[gcp]"``); the code
imports the client libraries only when it uses them.

Each provider package declares what it offers, in its ``__init__``, and the
core and the orchestrators read those declarations, so they name no provider
(``tests/test_provider_registry.py`` checks it):

* ``WAREHOUSES``: warehouse name -> the module with its ``warehouse.*``
  functions (``debussy.provider.routing.warehouse``).
* ``TYPE_SYSTEMS``: ``type_system`` of a table definition -> ``"module:MAP"``,
  its type names and their ISO SQL types; ``DEFAULT_TYPE_SYSTEM`` is the ``name`` of the one a
  definition without ``type_system`` has, until 3.0; ``EXTENSION_TYPES`` are the
  provider's column types ISO SQL does not have (``debussy.core.contracts.types``).
* ``BUCKETS``: storage URI scheme -> the module with ``bucket_exists`` and
  ``create_bucket`` (``debussy.provider.routing.resources``, ``debussy env``).
* ``SECRET_STORES``: secret URI prefix -> ``"module:function"`` reading such
  a secret's text (``debussy.provider.connections.secrets``).
* ``FILE_SYSTEMS``: storage URI scheme -> the module that reads and writes
  its files (``debussy.provider.routing.storage``).
* ``STORAGE_DESTINATIONS``: ``storage.to_storage`` destination type ->
  ``"module:function"`` that copies a file there, locally
  (``debussy.provider.routing.storage.copy_file``).
* ``STORAGE_SCHEMES``: platform type -> the scheme of its storage URIs
  (``ConfigEnvironment.storage_uri``); ``none`` gives the scheme used when the
  environment has no platform.
* ``BUCKET_URIS``: platform type -> ``"module:function"`` building the URI of
  a bucket value when ``<scheme>://<value>`` is not enough (Azure's storage
  account). The module imports no client library.
* ``WAREHOUSE_LOAD_SCHEMES``: warehouse -> the storage schemes it loads from;
  an environment whose platform it cannot read fails to load.
* ``WAREHOUSE_FILE_TYPES``: warehouse -> ISO type name -> the ISO type its
  columns have in the raw vault's files, for the types the warehouse cannot
  read from a file as they are (its ``load`` converts them back).
* ``WAREHOUSE_CONNECTIONS``: warehouses that are a service of their own ->
  the default id of their ``warehouse.connection_id`` (``debussy init``).
* ``SCAFFOLD``: platform type -> the module with its part of a new environment
  file (defaults and the questions that change them, ``debussy init``)
  (``debussy.core.config.environment.scaffold``).
* ``WAREHOUSE_VARIABLES``: a variable that, when set, picks a warehouse
  (``debussy.provider.routing.warehouse.configured_warehouse``).
* ``FLAT_LAYOUT``: the provider and warehouse of the flat environment layout
  of earlier versions, declared by the provider it ran on.
* ``LOCAL_ACTIONS``: action name -> ``"module:function"`` the local
  orchestrator runs (``debussy.orchestrator.local.actions``).
* ``DBT_PROFILES``: dbt adapter type -> ``"module:function"`` filling a
  target of a dbt profiles file on local runs (``debussy.engine.dbt.profiles``).
* ``EXTRAS``: top-level module of a client library -> the extra that installs
  it, so a missing one is reported as ``pip install "debussy[<extra>]"``
  (``missing_extra``).
* ``AIRFLOW``: the module with the provider's Airflow side, which may declare
  ``OPERATOR_ACTIONS``, ``FACTORIES``, ``AIRFLOW_WAREHOUSES`` and ``STORAGES``
  (``debussy.orchestrator.airflow``). Only the orchestrator imports it.

Adding a provider: create ``debussy/provider/<kind>/<name>/``, declare what
it offers, and add the package to ``PROVIDER_PACKAGES``. A provider of a new
kind (such as ``api/`` for sources that are web APIs) adds the kind's
package too; ``tests/test_code_layout.py`` checks the layout.
"""

from importlib import import_module

#: Every provider package.
PROVIDER_PACKAGES = (
    "debussy.provider.cloud.gcp",
    "debussy.provider.cloud.aws",
    "debussy.provider.cloud.azure",
    "debussy.provider.transfer.sftp",
    "debussy.provider.cloud.nocloud",
    "debussy.provider.platform.actian",
)

#: The provider of runs with nothing configured: local folders stand in for
#: buckets (the storage root) and a DuckDB file for the warehouse. The
#: neutral packages reach it through ``local()``, so they name no provider.
LOCAL_PROVIDER = "debussy.provider.cloud.nocloud"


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


def local():
    """The local provider's package (``LOCAL_PROVIDER``).

    It has ``storage_root()``, ``local_uri()``, the default DuckDB and storage paths.
    """
    return import_module(LOCAL_PROVIDER)


def missing_extra(error: BaseException) -> str | None:
    """A message naming the extra to install for a missing client library.

    It is for a ``ModuleNotFoundError`` of a client library a provider declares in
    ``EXTRAS``; else ``None``.
    """
    if not isinstance(error, ModuleNotFoundError) or not error.name:
        return None
    extra = declared("EXTRAS").get(error.name.split(".")[0])
    if extra is None:
        return None
    return f'No module named {error.name!r}: pip install "debussy[{extra}]"'
