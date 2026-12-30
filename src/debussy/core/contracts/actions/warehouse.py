"""The warehouse actions: what motifs ask of a warehouse, without naming one.

Motifs describe tables, loads, queries and extracts as named actions with
plain params. This module is the contract: the actions and what their params
mean. It names no warehouse. The providers implement it, each warehouse its
own way (``debussy.routing.warehouse`` lists them, explains how to add one,
and decides which one runs). The environment's ``warehouse`` (``warehouse:
<name>`` in the YAML) is read here (``configured_warehouse``); a provider
setting may pick another, and a run with none is up to the orchestrator.

Actions and their params:

``warehouse.create_table``
    ``table``, ``description``, ``columns``, ``type_system``, ``partitioning``, ``external``,
    ``if_exists`` (``log``, ``ignore`` or ``fail``), ``connection_id``. An existing table is
    kept unless ``if_exists`` is ``fail``.
``warehouse.update_table``
    ``table``, ``description``, ``columns``, ``type_system``, ``partitioning``,
    ``connection_id``. Adds new columns and updates the table and column descriptions.
``warehouse.load``
    ``table``, ``source_uris``, ``source_format``, ``partition``,
    ``hive_partitioning_prefix``, ``columns``, ``type_system``, ``write_mode``,
    ``create_mode``, ``schema_update_options``, ``connection_id``.
``warehouse.query``
    ``sql``, ``destination_table``, ``write_mode``, ``create_mode``,
    ``partitioning``, ``partition``, ``connection_id``.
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
* ``description``: optional text about the table. A missing or blank description
  of a table or column asks for no change.
* ``columns``: a list of column dicts with ``name``, ``type``, ``mode``
  (``NULLABLE``, ``REQUIRED`` or ``REPEATED``), ``description`` and, for a
  ``ROW``, its ``fields``. A warehouse ignores the keys it has no use for
  (``policy_tags`` outside BigQuery), and refuses a type that would change the
  column's values.
* ``type_system``: the names the ``columns`` types use, ``iso`` (ISO SQL, such as
  ``VARCHAR``, ``DECIMAL(10, 2)``, ``TIMESTAMP WITH TIME ZONE``) in every motif of
  Debussy. Without it they are read as in a table definition that names none
  (``debussy.core.contracts.types``).
* ``partitioning``: ``{"type": "DAY", "field": ..., "expiration_ms": ...}``
  (``HOUR``, ``DAY``, ``MONTH`` or ``YEAR``), or ``None``.
* ``partition``: one partition of the table to write, such as ``20240131``
  for a ``DAY`` partitioning. ``write_mode="truncate"`` then replaces only
  that partition.
* ``write_mode``: ``append``, ``truncate`` or ``empty`` (fail if the table,
  or the partition, has rows). A ``warehouse.query`` that truncates the whole
  table also gives it the columns of the query. ``create_mode``: ``if_needed`` or ``never``.
* ``connection_id``: the warehouse's connection (an Airflow connection, or
  the ``DEBUSSY__GCP__<CONN_ID>`` credentials of a local run).

Params a warehouse does not know are passed to it as they are (for BigQuery,
operator arguments such as ``location`` or ``project_id``).
"""

import logging
import os

log = logging.getLogger(__name__)

CREATE_TABLE = "warehouse.create_table"
UPDATE_TABLE = "warehouse.update_table"
LOAD = "warehouse.load"
QUERY = "warehouse.query"

#: The partition id of each time partitioning type, as a ``strftime`` format
#: (``20240131`` for a ``DAY`` partition).
PARTITION_FORMATS = {"YEAR": "%Y", "MONTH": "%Y%m", "DAY": "%Y%m%d", "HOUR": "%Y%m%d%H"}


def logical_date_partition(partition_type: str) -> str:
    """The template of the partition of the run's logical date.

    It is for the ``partition`` param (``{{ logical_date.strftime('%Y%m%d') }}`` for
    ``DAY``).
    """
    try:
        pattern = PARTITION_FORMATS[partition_type.upper()]
    except KeyError:
        raise ValueError(
            f"Unknown partition type {partition_type!r}: use "
            f"{', '.join(PARTITION_FORMATS)}"
        ) from None
    return f"{{{{ logical_date.strftime('{pattern}') }}}}"


EXTRACT = "warehouse.extract"

#: Every warehouse action.
ACTIONS = (CREATE_TABLE, UPDATE_TABLE, LOAD, QUERY, EXTRACT)

WRITE_MODES = ("append", "truncate", "empty")
CREATE_MODES = ("if_needed", "never")
PARTITION_TYPES = ("HOUR", "DAY", "MONTH", "YEAR")


def fit_description(value: str | None, limit: int | None = None) -> str | None:
    """Keep non-blank text up to the warehouse's limit, without logging the text."""
    if value is None:
        return None
    if not isinstance(value, str) or "\x00" in value:
        log.warning("Skipping an invalid table or column description")
        return None
    if not value.strip():
        return None
    if limit is not None and len(value) > limit:
        log.warning("Truncating a table or column description to %d characters", limit)
        return value[:limit]
    return value


def descriptions(
    description: str | None, columns: list[dict], limit: int | None = None
) -> dict[str | None, str]:
    """Comments by column name, with ``None`` for the table itself."""
    comments = {}
    if text := fit_description(description, limit):
        comments[None] = text
    for column in columns:
        if text := fit_description(column.get("description"), limit):
            comments[column["name"]] = text
    return comments


def split_table(table: str) -> tuple[str, str, str]:
    """The catalog, schema and table of ``<catalog>.<schema>.<table>``.

    These are the ANSI SQL names (see the module docstring).
    """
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


def configured_warehouse() -> str | None:
    """The name of the environment's warehouse, else ``None``.

    The providers say which names exist, which settings pick one, and what a run with
    none uses (``debussy.routing.warehouse``).
    """
    name = os.environ.get(WAREHOUSE_TYPE_VARIABLE)
    return name.lower() if name else None
