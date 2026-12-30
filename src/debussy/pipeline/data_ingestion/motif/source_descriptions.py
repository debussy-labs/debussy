"""Apply source comments after a load, which can replace the raw table's schema."""

import logging

from debussy.connections import is_secret_uri, resolve_connection
from debussy.connections.orchestrated import SETTINGS, connection_reader
from debussy.core.contracts import types
from debussy.core.contracts.actions.warehouse import fit_description
from debussy.core.contracts.tasks import TaskSpec
from debussy.core.model.motif import MotifBase
from debussy.engine.pandas.source import open_source
from debussy.pipeline.data_ingestion.config.movement_parameters import (
    RdbmsDataIngestionMovementParameters,
)
from debussy.pipeline.data_ingestion.config.rdbms import ConfigRdbmsDataIngestion
from debussy.routing import warehouse as warehouses
from debussy.routing.query import Query

log = logging.getLogger(__name__)


class SourceDescriptionsMotif(MotifBase):
    """Copy comments only for an RDBMS movement that asks for them."""

    group_tasks = False
    config: ConfigRdbmsDataIngestion

    def __init__(
        self, movement_parameters: RdbmsDataIngestionMovementParameters, table_uri: str
    ):
        super().__init__()
        self.movement_parameters = movement_parameters
        self.table_uri = table_uri

    def tasks(self):
        environment = self.config.environment
        table = self.movement_parameters.raw_table_definition
        return [
            TaskSpec(
                name="copy_source_descriptions",
                action=copy_source_descriptions,
                params={
                    "source_type": self.config.source_type,
                    "connection": self.config.source_connection,
                    "database": self.config.source_name,
                    "query": self.movement_parameters.extraction_query,
                    "storage_conn_id": environment.storage_connection_id(
                        environment.raw_vault_bucket
                    ),
                    "target": {
                        "table": self.table_uri,
                        "connection_id": environment.warehouse_connection_id,
                        "columns": table.columns(),
                        "type_system": types.ISO,
                        "partitioning": table.partitioning_dict(),
                        "description": table.description,
                    },
                },
                templated=frozenset({"query"}),
            )
        ]


def copy_source_descriptions(
    source_type: str,
    connection: str,
    database: str,
    query: str,
    storage_conn_id: str | None,
    target: dict,
) -> None:
    """Fill missing descriptions at execution, never during plan or DAG construction.

    The normal warehouse actions have already created or updated the schema. This
    optional task can fail to read or write comments without blocking the load.
    Keep catalog text out of task results, templates and run summaries.
    """
    try:
        read = None if is_secret_uri(connection) else connection_reader(SETTINGS)
        settings = (
            read(connection)
            if read
            else resolve_connection(connection, storage_conn_id=storage_conn_id)
        )
        with open_source(source_type, settings, database) as source:
            columns = source.describe(query, "Cannot describe the extraction query")
            comments = {
                col.name.lower(): fit_description(col.comment) for col in columns
            }
            table = Query(query).single_table
            description = target.get("description")
            if description is None and table:
                description = fit_description(source.table_comment(table))

        # Some warehouses take a complete schema. Preserve the existing fields,
        # including partition columns, without changing the task's own params.
        updated = {**target, "columns": []}
        if description:
            updated["description"] = description
        for column in target["columns"]:
            comment = comments.get(column["name"].lower())
            if comment and column.get("description") is None:
                column = {**column, "description": comment}
            updated["columns"].append(column)
        if updated != target:
            provider = warehouses.implementation(warehouses.local_warehouse())
            provider.update_table(**updated)
    except Exception as error:
        # Driver errors may contain credentials, SQL or private catalog text.
        log.warning("Cannot copy source descriptions (%s)", type(error).__name__)
