"""A new ``bigquery_ingestion``, from tables and queries of BigQuery."""

from debussy.application.errors import ApplicationError, RequestError, error_message
from debussy.application.new.ingestion import (
    Ingestion,
    TableToIngest,
    changed_column,
    files,
    partition_granularity,
    storage_connection,
)
from debussy.application.new.pipeline import (
    QUERY_OPTIONS,
    Request,
    ask_movements,
    check_names,
    check_options,
    identifier,
    query_or_table,
)
from debussy.application.new.synthetic import read_columns
from debussy.application.schema.definition import SourceColumn, source_columns
from debussy.routing import warehouse as warehouses

WAREHOUSE = "bigquery"
_OPTIONS = (*QUERY_OPTIONS, "connection", "columns")
_QUOTE = "`"
#: BigQuery reads the text as the type of the column it is compared with.
_TIMESTAMP = "'{value}'"


def write(request: Request) -> dict[str, str]:
    """The files of the pipeline."""
    if request.warehouse != WAREHOUSE:
        raise ApplicationError(
            f"The environment's warehouse is {request.warehouse}: a {request.type} is for "
            f"{WAREHOUSE}"
        )
    defaults = request.given.movement_defaults
    for options in (defaults, *request.given.movements):
        check_options(request.type, options, _OPTIONS)
    given = [
        {**defaults, **options}
        for options in request.given.movements or ask_movements(request)
    ]
    check_names([identifier(options["name"]) for options in given])
    connections = {
        options["connection"] for options in given if options.get("connection")
    }
    if len(connections) > 1:
        raise ApplicationError(
            f"One connection reads BigQuery, not {', '.join(sorted(connections))}"
        )
    connection = connections.pop() if connections else storage_connection(request)
    tables = [_read(request, options, connection) for options in given]
    return files(
        request,
        Ingestion(
            source_type=WAREHOUSE,
            database=request.name,
            connection=None,
            extract_connection=connection,
            tables=tables,
            timestamp=_TIMESTAMP,
            granularity=partition_granularity(request.schedule, request.dialog.warn),
        ),
    )


def _read(request: Request, options: dict, connection: str) -> TableToIngest:
    name = identifier(options["name"])
    query, table = query_or_table(
        request, name, options, f"{name}: BigQuery query, or the table to read"
    )
    from_ = f"{_QUOTE}{table.strip(_QUOTE)}{_QUOTE}" if table else ""
    # The table and the query are the user's own.
    reads = query or f"SELECT * FROM {from_}"  # noqa: S608
    columns = _columns(name, options.get("columns"), reads, connection)
    # A query of the user is loaded whole: what it filters is theirs to say.
    changed = changed_column(name, columns, request) if table else None
    return TableToIngest(
        movement=name,
        from_=from_,
        names=[_quoted(column.name) for column in columns],
        columns=columns,
        changed=changed,
        changed_name=_quoted(changed) if changed else None,
        description=None,
        query=query,
    )


def _quoted(name: str) -> str:
    return f"{_QUOTE}{name}{_QUOTE}"


def _columns(
    name: str, given: str | None, query: str, connection: str
) -> list[SourceColumn]:
    """The columns of ``query``: the ones ``given``, else the ones BigQuery says."""
    if given:
        return [
            SourceColumn(column, str(kind), nullable=True, comment=None)
            for column, kind in read_columns(given).items()
        ]
    try:
        native = warehouses.implementation(WAREHOUSE).describe(query, connection)
    except Exception as error:  # credentials, network, a query that is wrong
        raise RequestError(
            f"{name}: BigQuery cannot say the columns, which {{columns}} gives too: "
            f"{error_message(error)}",
            "columns",
        ) from None
    return source_columns(native, lambda column: column.type, WAREHOUSE)
