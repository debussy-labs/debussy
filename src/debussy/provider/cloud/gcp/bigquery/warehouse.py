"""The warehouse actions on BigQuery.

``bigquery_request`` turns a ``warehouse.*`` action and its neutral params
(``debussy.core.contracts.actions.warehouse``) into the BigQuery action and params that run
it: ``bigquery.create_table`` and ``bigquery.update_table`` with a REST table
resource, or ``bigquery.insert_job`` with a REST job configuration. The
Airflow side (``debussy.orchestrator.airflow.integrations.gcp``) builds the BigQuery operators
from it; the functions below run it locally with the client libraries
(``debussy.provider.cloud.gcp.bigquery.client``).
"""

import logging
from collections.abc import Iterable

from debussy.core.contracts import types
from debussy.core.contracts.actions import warehouse
from debussy.core.contracts.rows import Rows, cut_rows
from debussy.provider.cloud.gcp import bigquery
from debussy.provider.cloud.gcp.bigquery.client import without_none
from debussy.provider.cloud.gcp.bigquery.jobs import (
    BigQueryJobMixin,
    BigQueryTimePartitioning,
)
from debussy.provider.cloud.gcp.bigquery.types import field, iso_type
from debussy.provider.cloud.gcp.credentials import DEFAULT_CONN_ID

log = logging.getLogger(__name__)

#: BigQuery's limit on a table description, in characters.
TABLE_DESCRIPTION_LIMIT = 16_384

_WRITE_DISPOSITIONS = {
    "append": "WRITE_APPEND",
    "truncate": "WRITE_TRUNCATE",
    "empty": "WRITE_EMPTY",
}
_CREATE_DISPOSITIONS = {"if_needed": "CREATE_IF_NEEDED", "never": "CREATE_NEVER"}

# Neutral params every action takes, which are not passed on to BigQuery.
_COMMON = {"connection_id", "type_system"}
_PARAMS = {
    warehouse.CREATE_TABLE: {
        "table",
        "description",
        "columns",
        "partitioning",
        "external",
        "if_exists",
    },
    warehouse.UPDATE_TABLE: {"table", "description", "columns", "partitioning"},
    warehouse.LOAD: {
        "table",
        "source_uris",
        "source_format",
        "partition",
        "hive_partitioning_prefix",
        "columns",
        "write_mode",
        "create_mode",
        "schema_update_options",
    },
    warehouse.QUERY: {
        "sql",
        "destination_table",
        "write_mode",
        "create_mode",
        "partitioning",
        "partition",
    },
    warehouse.EXTRACT: {
        "table",
        "destination_uris",
        "format",
        "field_delimiter",
        "print_header",
        "compression",
    },
}

_jobs = BigQueryJobMixin()


def _write(mode):
    return _WRITE_DISPOSITIONS[warehouse.check_write_mode(mode)] if mode else None


def _warn_full_replace(table: str, partition: str | None, mode) -> None:
    if mode == "truncate" and not partition:
        log.warning(
            "write_mode truncate without a partition replaces the whole table %s",
            table,
        )


def _create(mode):
    return _CREATE_DISPOSITIONS[warehouse.check_create_mode(mode)] if mode else None


def time_partitioning(partitioning: dict | None) -> BigQueryTimePartitioning | None:
    """The BigQuery time partitioning of a neutral ``partitioning``."""
    if not partitioning:
        return None
    return BigQueryTimePartitioning(
        type=partitioning["type"],
        expiration_ms=partitioning.get("expiration_ms"),
        field=partitioning.get("field"),
    )


def column_type(column: dict) -> str:
    """The BigQuery type of an ISO column; ``ValueError`` when it has none."""
    return field(column)["type"]


def _fields(params: dict) -> list | None:
    """The ``columns`` of an action as the fields of a REST table schema."""
    columns = types.iso_columns(params.get("columns"), params.get("type_system"))
    return [field(column) for column in columns] if columns else columns


def _table_resource(action: str, params: dict) -> dict:
    resource = {}
    if description := warehouse.fit_description(
        params.get("description"), TABLE_DESCRIPTION_LIMIT
    ):
        resource["description"] = description
    columns = _fields(params)
    external = params.get("external")
    if external:
        # Keep explicit fields on the table. Without them BigQuery infers the
        # schema from the files, including Hive partition columns.
        if columns:
            resource["schema"] = {"fields": columns}
        prefix = external["source_uri_prefix"]
        source_format = external.get("format", "PARQUET").upper()
        options = {}
        if external.get("hive_partitioning", True):
            options["hivePartitioningOptions"] = {
                "mode": "AUTO",
                "sourceUriPrefix": prefix,
            }
        options["sourceFormat"] = source_format
        options["sourceUris"] = [f"{prefix}/*.{source_format.lower()}"]
        return {**resource, "type": "EXTERNAL", "externalDataConfiguration": options}
    if columns is not None or action == warehouse.CREATE_TABLE:
        resource["schema"] = {"fields": columns or []}
    if action == warehouse.UPDATE_TABLE:
        # A PATCH must omit unset fields, including nested descriptions, on
        # both the native operator and the client path.
        resource["partitioning"] = params.get("partitioning")
        return without_none(resource)
    partitioning = time_partitioning(params.get("partitioning"))
    if partitioning:
        resource["timePartitioning"] = partitioning.to_dict()
    return resource


def _is_json(column: dict) -> bool:
    return column["type"] == "JSON" and column.get("mode") != "REPEATED"


def _json_load_configuration(
    params: dict, table: str, fields: list, hive_partitioning: dict | None
) -> dict:
    """The query job that loads Parquet files with ``JSON`` columns.

    A load job cannot fill a ``JSON`` column from Parquet, so a query reads the files
    as a temporary external table and parses those columns. Unlike a load job, it is
    billed for the bytes it reads.
    """
    columns = [
        {**column, "type": "STRING"} if _is_json(column) else column
        for column in fields
    ]
    parsed = ", ".join(
        f"PARSE_JSON(`{column['name']}`, wide_number_mode => 'round')"
        f" AS `{column['name']}`"
        for column in fields
        if _is_json(column)
    )
    configuration = _jobs.query_configuration(
        sql_query=f"SELECT * REPLACE ({parsed}) FROM raw_vault_files",  # noqa: S608
        destination_table=table,
        create_disposition=_create(params.get("create_mode")),
        write_disposition=_write(params.get("write_mode")),
    )
    uris = params["source_uris"]
    files = {
        "sourceFormat": "PARQUET",
        "sourceUris": [uris] if isinstance(uris, str) else uris,
        "schema": {"fields": columns},
    }
    if hive_partitioning:
        files["hivePartitioningOptions"] = hive_partitioning
    configuration["query"]["tableDefinitions"] = {"raw_vault_files": files}
    if params.get("schema_update_options"):
        configuration["query"]["schemaUpdateOptions"] = params["schema_update_options"]
    return configuration


def _configuration(action: str, params: dict) -> dict:
    if action == warehouse.LOAD:
        prefix = params.get("hive_partitioning_prefix")
        table = params["table"]
        _warn_full_replace(table, params.get("partition"), params.get("write_mode"))
        if params.get("partition"):
            table = f"{table}${params['partition']}"
        fields = _fields(params)
        source_format = params.get("source_format", "PARQUET").upper()
        hive_partitioning = (
            {"mode": "AUTO", "sourceUriPrefix": prefix} if prefix else None
        )
        if source_format == "PARQUET" and any(map(_is_json, fields or [])):
            return _json_load_configuration(params, table, fields, hive_partitioning)
        return _jobs.load_configuration(
            destination_table=table,
            source_uris=params["source_uris"],
            source_format=source_format,
            write_disposition=_write(params.get("write_mode")),
            create_disposition=_create(params.get("create_mode")),
            schema={"fields": fields} if fields is not None else None,
            schema_update_options=params.get("schema_update_options"),
            hive_partitioning_options=hive_partitioning,
        )
    if action == warehouse.QUERY:
        destination = params.get("destination_table")
        if destination:
            _warn_full_replace(
                destination, params.get("partition"), params.get("write_mode")
            )
        if destination and params.get("partition"):
            # A partition decorator: WRITE_TRUNCATE replaces that partition.
            destination = f"{destination}${params['partition']}"
        return _jobs.query_configuration(
            sql_query=params["sql"],
            destination_table=destination,
            create_disposition=_create(params.get("create_mode")),
            write_disposition=_write(params.get("write_mode")),
            time_partitioning=time_partitioning(params.get("partitioning")),
        )
    if action == warehouse.EXTRACT:
        return _jobs.extract_configuration(
            params["table"],
            params["destination_uris"],
            params.get("field_delimiter"),
            params.get("format", "CSV").upper(),
            params.get("print_header"),
            params.get("compression"),
        )
    raise ValueError(f"{action} is not a BigQuery job")


def bigquery_request(action: str, params: dict) -> tuple[str, dict]:
    """The BigQuery action and params that run the warehouse ``action``.

    Params the action does not know (``location``, ``project_id``...) are
    passed on as they are.
    """
    if action not in _PARAMS:
        raise ValueError(f"Unknown warehouse action {action!r}")
    known = _PARAMS[action] | _COMMON
    extra = {key: value for key, value in params.items() if key not in known}
    connection = {"gcp_conn_id": params.get("connection_id") or DEFAULT_CONN_ID}
    if action in (warehouse.CREATE_TABLE, warehouse.UPDATE_TABLE):
        # BigQuery calls the catalog a project and the schema a dataset.
        project_id, dataset_id, table_id = warehouse.split_table(params["table"])
        request = {
            "project_id": project_id,
            "dataset_id": dataset_id,
            "table_id": table_id,
            "table_resource": _table_resource(action, params),
            **connection,
        }
        if action == warehouse.CREATE_TABLE:
            request["if_exists"] = params.get("if_exists", "log")
            return "bigquery.create_table", {**request, **extra}
        return "bigquery.update_table", {**request, **extra}
    return "bigquery.insert_job", {
        "configuration": _configuration(action, params),
        **connection,
        **extra,
    }


def _run(action: str, params: dict) -> str:
    name, request = bigquery_request(action, params)
    return getattr(bigquery, name.partition(".")[2])(**request)


def create_table(**params) -> str:
    """``warehouse.create_table`` on BigQuery. Returns the table id."""
    return _run(warehouse.CREATE_TABLE, params)


def update_table(**params) -> str:
    """``warehouse.update_table`` on BigQuery. Returns the table id."""
    return _run(warehouse.UPDATE_TABLE, params)


def load(**params) -> str:
    """``warehouse.load`` on BigQuery: a load job. Returns the number of rows."""
    return bigquery.write_rows(**bigquery_request(warehouse.LOAD, params)[1])


def query(**params) -> str:
    """``warehouse.query`` on BigQuery: a query job.

    Returns the number of rows that it wrote.
    """
    return bigquery.write_rows(**bigquery_request(warehouse.QUERY, params)[1])


def extract(**params) -> str:
    """``warehouse.extract`` on BigQuery: an extract job.

    Returns the job id.
    """
    return _run(warehouse.EXTRACT, params)


# ---------------------------------------------------------------------------
# Schemas (debussy env check / create)
# ---------------------------------------------------------------------------
def describe(query: str, connection_id: str | None = None) -> list[types.NativeColumn]:
    """The columns of ``query``, with ISO types. It is a dry run: it reads no row."""
    client = bigquery.bigquery_client(connection_id)
    job = client.create_job(
        {"query": {"query": query, "useLegacySql": False}, "dryRun": True}
    )
    if not job.schema:
        raise ValueError("The query returns no columns")
    return [
        types.NativeColumn(
            name=column["name"],
            type=iso_type(column),
            nullable=column.get("mode") != "REQUIRED",
            comment=column.get("description") or None,
        )
        for column in (item.to_api_repr() for item in job.schema)
    ]


#: What a query of ``read`` may read, since BigQuery charges by the bytes.
MOST_BYTES = 10 * 1024**3


def tables(
    catalog: str, schemas: list[str], connection_id: str | None = None
) -> list[str]:
    """The tables and the views of the datasets ``schemas`` that exist."""
    from google.api_core.exceptions import NotFound

    client = bigquery.bigquery_client(connection_id)
    found = []
    for schema in schemas:
        try:
            names = [
                item.table_id for item in client.list_tables(f"{catalog}.{schema}")
            ]
        except NotFound:
            continue
        found += [f"`{catalog}.{schema}.{name}`" for name in sorted(names)]
    return found


def columns(
    tables: Iterable[str], connection_id: str | None = None
) -> dict[str, list[tuple[str, str]]]:
    """The names and the ISO types of the columns of each of ``tables``."""
    client = bigquery.bigquery_client(connection_id)
    return {
        table: [
            (column.name, iso_type(column.to_api_repr()).lower())
            for column in client.get_table(table.strip("`")).schema
        ]
        for table in tables
    }


def read(query: str, limit: int, connection_id: str | None = None) -> Rows:
    """The first rows of ``query``, a ``SELECT`` that reads ``MOST_BYTES`` at most."""
    client = bigquery.bigquery_client(connection_id)
    configuration = {"query": query, "useLegacySql": False}
    plan = client.create_job({"query": configuration, "dryRun": True})
    if plan.statement_type != "SELECT":
        raise ValueError("Only a SELECT can run here")
    if plan.total_bytes_processed > MOST_BYTES:
        raise ValueError(
            f"The query reads {plan.total_bytes_processed / 1024**3:.1f} GB, and the "
            f"limit here is {MOST_BYTES / 1024**3:.0f} GB: name fewer columns, or "
            "filter by the partition"
        )
    limited = {**configuration, "maximumBytesBilled": str(MOST_BYTES)}
    result = client.create_job({"query": limited}).result(max_results=limit + 1)
    return cut_rows(
        [item.name for item in result.schema], [row.values() for row in result], limit
    )


def schema_exists(
    catalog: str, schema: str, connection_id: str | None = None, location=None
) -> bool:
    """Whether the dataset ``<catalog>.<schema>`` exists."""
    from google.api_core.exceptions import NotFound

    from debussy.provider.cloud.gcp.bigquery.client import bigquery_client

    client = bigquery_client(connection_id or DEFAULT_CONN_ID, project=catalog)
    try:
        client.get_dataset(f"{catalog}.{schema}")
    except NotFound:
        return False
    return True


def create_schema(
    catalog: str, schema: str, connection_id: str | None = None, location=None
) -> str:
    """Create the dataset ``<catalog>.<schema>`` in ``location``."""
    from google.cloud import bigquery as bq

    from debussy.provider.cloud.gcp.bigquery.client import bigquery_client

    client = bigquery_client(connection_id or DEFAULT_CONN_ID, project=catalog)
    dataset = bq.Dataset(f"{catalog}.{schema}")
    if location:
        dataset.location = location
    client.create_dataset(dataset, exists_ok=True)
    return f"{catalog}.{schema}"
