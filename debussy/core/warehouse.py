"""The warehouse actions: what motifs ask of a warehouse, without naming one.

Motifs describe tables, loads, queries and extracts as named actions with
plain params. This module is the contract: the actions and what their params
mean. It names no warehouse. The providers implement it, each warehouse its
own way (``debussy.provider.warehouses`` lists them and explains how to add
one): BigQuery (``debussy.provider.gcp.bigquery.warehouse``) builds the BigQuery
requests, DuckDB (``debussy.provider.nocloud.duckdb.warehouse``) runs DuckDB SQL.
Which one runs is configuration (``configured_warehouse``): the environment's
``warehouse`` (``warehouse: <name>`` in the YAML), or
``debussy run --warehouse <file>``, which sets
``DEBUSSY__NOCLOUD__WAREHOUSE`` and picks DuckDB. Without one, a local run
uses DuckDB with a warning, and an Airflow DAG fails to build.

Actions and their params:

``warehouse.create_table``
    ``table``, ``columns``, ``partitioning``, ``external``, ``if_exists``
    (``log``, ``ignore`` or ``fail``), ``connection_id``. An existing table is
    kept unless ``if_exists`` is ``fail``.
``warehouse.update_table``
    ``table``, ``columns``, ``partitioning``, ``connection_id``. Adds new
    columns and updates their descriptions.
``warehouse.load``
    ``table``, ``source_uris``, ``source_format``, ``partition``,
    ``hive_partitioning_prefix``, ``columns``, ``write_mode``,
    ``create_mode``, ``schema_update_options``, ``connection_id``.
``warehouse.query``
    ``sql``, ``destination_table``, ``write_mode``, ``create_mode``,
    ``partitioning``, ``connection_id``.
``warehouse.extract``
    ``table``, ``destination_uris``, ``format``, ``field_delimiter``,
    ``print_header``, ``compression``, ``connection_id``.

The common params:

* ``table``: ``<catalog>.<schema>.<table>``. The core adopts the ANSI SQL
  standard names for the three levels of a table name (catalog, schema,
  table; ISO/IEC 9075), so the contract does not take any one warehouse's
  vocabulary. Most warehouses have the same three levels under their own
  names: BigQuery calls them project, dataset and table; Snowflake, Redshift,
  Synapse and Actian database, schema and table; Databricks (Unity Catalog)
  catalog, schema and table. Each warehouse maps the ANSI names to its own in
  its provider module; DuckDB ignores the catalog.
* ``columns``: a list of column dicts with ``name``, ``type`` (a standard SQL
  type such as ``STRING``, ``INT64``, ``TIMESTAMP``), ``mode``
  (``NULLABLE``, ``REQUIRED`` or ``REPEATED``), ``description`` and, for a
  ``RECORD``, its ``fields``. A warehouse ignores the keys it has no use for
  (``policy_tags`` outside BigQuery).
* ``partitioning``: ``{"type": "DAY", "field": ..., "expiration_ms": ...}``
  (``HOUR``, ``DAY``, ``MONTH`` or ``YEAR``), or ``None``.
* ``partition``: one partition of the table to write, such as ``20240131``
  for a ``DAY`` partitioning. ``write_mode="truncate"`` then replaces only
  that partition.
* ``write_mode``: ``append``, ``truncate`` or ``empty`` (fail if the table,
  or the partition, has rows). ``create_mode``: ``if_needed`` or ``never``.
* ``connection_id``: the warehouse's connection (an Airflow connection, or
  the ``DEBUSSY__GCP__<CONN_ID>`` credentials of a local run).

Params a warehouse does not know are passed to it as they are (for BigQuery,
operator arguments such as ``location`` or ``project_id``).
"""

import os

CREATE_TABLE = "warehouse.create_table"
UPDATE_TABLE = "warehouse.update_table"
LOAD = "warehouse.load"
QUERY = "warehouse.query"
EXTRACT = "warehouse.extract"

#: Every warehouse action.
ACTIONS = (CREATE_TABLE, UPDATE_TABLE, LOAD, QUERY, EXTRACT)

WRITE_MODES = ("append", "truncate", "empty")
CREATE_MODES = ("if_needed", "never")
PARTITION_TYPES = ("HOUR", "DAY", "MONTH", "YEAR")


def split_table(table: str) -> tuple[str, str, str]:
    """The catalog, schema and table of ``<catalog>.<schema>.<table>`` (the
    ANSI SQL names, see the module docstring)."""
    catalog, _, rest = table.partition(".")
    schema, _, name = rest.partition(".")
    if not catalog or not schema or not name:
        raise ValueError(f"Expected <catalog>.<schema>.<table>, got {table!r}")
    return catalog, schema, name


def check_write_mode(write_mode: str | None) -> str | None:
    if write_mode is not None and write_mode not in WRITE_MODES:
        raise ValueError(f"write_mode must be one of {WRITE_MODES}, not {write_mode!r}")
    return write_mode


def check_create_mode(create_mode: str | None) -> str | None:
    if create_mode is not None and create_mode not in CREATE_MODES:
        raise ValueError(
            f"create_mode must be one of {CREATE_MODES}, not {create_mode!r}"
        )
    return create_mode


#: Set from the environment YAML's ``warehouse`` (``ConfigEnvironment``).
WAREHOUSE_TYPE_VARIABLE = "DEBUSSY__WAREHOUSE"
#: The DuckDB file (``debussy.provider.nocloud``); setting it picks DuckDB.
DUCKDB_PATH_VARIABLE = "DEBUSSY__NOCLOUD__WAREHOUSE"
#: The warehouse of a local run when none is configured.
DEFAULT_WAREHOUSE = "duckdb"


def configured_warehouse() -> str | None:
    """The name of the configured warehouse: ``duckdb`` when a DuckDB file is
    set (``debussy run --warehouse``), else the environment's ``warehouse``,
    else ``None``. The providers say which names exist
    (``debussy.provider.warehouses``)."""
    if os.environ.get(DUCKDB_PATH_VARIABLE):
        return "duckdb"
    name = os.environ.get(WAREHOUSE_TYPE_VARIABLE)
    return name.lower() if name else None


def warehouse_type() -> str:
    """The configured warehouse, else ``duckdb``. The orchestrators decide
    what a missing configuration means
    (``debussy.provider.warehouses.local_warehouse`` and
    ``airflow_warehouse``)."""
    return configured_warehouse() or DEFAULT_WAREHOUSE
