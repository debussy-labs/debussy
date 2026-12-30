"""Integrations with where the data and the credentials are.

One package per provider, grouped by kind:

* ``cloud/``: where pipelines run and keep their files (storage, credentials,
  Spark runners, the cloud's warehouse): ``gcp``, ``aws``, ``azure``, and
  ``nocloud``, this machine standing in for a cloud (environment type
  ``none``: local folders, DuckDB, local Spark).
* ``platform/``: data platforms that run on any cloud: ``actian``.
* ``database/``: relational databases: ``mysql``, ``postgresql``, ``mssql``, ``sqlite``.
* ``transfer/``: ways to move files that are no cloud's storage: ``sftp``.

The packages that use them name no provider: ``debussy.routing`` picks the provider that
implements a contract, and ``debussy.connections`` finds a connection's settings and
secrets, both from the declarations below.

A provider knows no orchestrator. Its functions use the client libraries, and get the
credentials an orchestrator keeps through ``debussy.connections.orchestrated``. What a
provider has on one orchestrator only, such as Airflow's operators, is with the
orchestrator (``debussy.orchestrator.airflow.integrations``).

Each provider needs its extra (``pip install "debussy[gcp]"``); the code
imports the client libraries only when it uses them.

Each provider package declares what it offers, in its ``__init__``, and the
core and the orchestrators read those declarations, so they name no provider
(``tests/test_provider_registry.py`` checks it):

* ``WAREHOUSES``: warehouse name -> the module with its ``warehouse.*``
  functions (``debussy.routing.warehouse``).
* ``RDBMS``: relational database name -> the module with its entry: drivers, read-only
  session, upsert and column types (``debussy.routing.rdbms``).
* ``TYPE_SYSTEMS``: ``type_system`` of a table definition -> ``"module:MAP"``,
  its type names and their ISO SQL types; ``DEFAULT_TYPE_SYSTEM`` is the ``name`` of the one a
  definition without ``type_system`` has, until 3.0; ``EXTENSION_TYPES`` are the
  provider's column types ISO SQL does not have (``debussy.core.contracts.types``).
* ``BUCKETS``: storage URI scheme -> the module with ``bucket_exists`` and
  ``create_bucket`` (``debussy.routing.resources``, ``debussy env``).
* ``SECRET_STORES``: secret URI prefix -> ``"module:function"`` reading such
  a secret's text (``debussy.connections.secrets``).
* ``FILE_SYSTEMS``: storage URI scheme -> the module that reads and writes
  its files (``debussy.routing.storage``).
* ``STORAGE_DESTINATIONS``: ``storage.to_storage`` destination type ->
  ``"module:function"`` that copies a file there, locally
  (``debussy.routing.storage.copy_file``), or ``None`` when only Airflow copies to it.
  The reverse ETL accepts the types declared here.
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
* ``WAREHOUSE_SECONDS``: warehouse -> the digits of fractional seconds it keeps, when more
  than microseconds. Its ``load`` reads the columns with more from text
  (``is_exact_time`` in ``debussy.core.contracts.types``).
* ``WAREHOUSE_SQL``: warehouse -> how its SQL writes what the queries of a new pipeline
  need (``debussy new pipeline``): ``timestamp``, a time from the text ``{value}``;
  ``now``, the current time; ``quote``, the character around a column's name;
  ``reverse_etl_table``, the table of a reverse ETL movement,
  when ``<dataset>.<table>`` does not name it; and ``folder_time``, the ``strftime`` format
  of the times in the raw vault's folders, when it cannot read the default one.
* ``WAREHOUSE_CONNECTIONS``: warehouses that are a service of their own ->
  the default id of their ``warehouse.connection_id`` (``debussy init``).
* ``SCAFFOLD``: platform type -> the module with its part of a new environment
  file (defaults and the questions that change them, ``debussy init``)
  (``debussy.core.config.environment.scaffold``).
* ``WAREHOUSE_VARIABLES``: a variable that, when set, picks a warehouse
  (``debussy.routing.warehouse.configured_warehouse``).
* ``FLAT_LAYOUT``: the provider and warehouse of the flat environment layout
  of earlier versions, declared by the provider it ran on.
* ``LOCAL_ACTIONS``: action name -> ``"module:function"`` the local
  orchestrator runs (``debussy.orchestrator.local.actions``).
* ``DBT_PROFILES``: dbt adapter type -> ``"module:function"`` filling a
  target of a dbt profiles file on local runs (``debussy.engine.dbt.profiles``).
* ``EXTRAS``: top-level module of a client library -> the extra that installs
  it, so a missing one is reported as ``pip install "debussy[<extra>]"``
  (``debussy.registry.providers.missing_extra``).

Adding a provider: create ``src/debussy/provider/<kind>/<name>/``, declare what
it offers, and add the package to the entry points ``debussy.providers`` in
``pyproject.toml``. A provider of a new
kind (such as ``api/`` for sources that are web APIs) adds the kind's
package too; ``tests/test_code_layout.py`` checks the layout.

A provider can also be a distribution of its own, with a package anywhere that declares
the same constants and is named in the same entry points of its ``pyproject.toml``. A
name or a key another provider already has is an error.
"""
