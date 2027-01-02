"""The keys of the YAML of each type of pipeline, for who writes one in an editor.

What loads a pipeline checks it in full. This says which keys fit in a place, and finds the
ones that do not exist while the text is being written. The tests compare it with the
classes that read the YAML.
"""

import difflib
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass

import yaml
from yaml.reader import ReaderError

from debussy.core.config.shape import COMPOSITION_TYPE_KEY
from debussy.registry.orchestrators import names as orchestrators
from debussy.registry.pipelines import composition_types


@dataclass(frozen=True)
class Key:
    """A key, and what its value may have. A list has the keys of each of its items."""

    about: str = ""
    #: The keys of the value, or ``None`` when they are free.
    keys: "Mapping[str, Key] | None" = None
    #: Whether the value has names of the user, each with these ``keys``.
    by_name: bool = False
    #: The usual values.
    values: tuple[str, ...] = ()


@dataclass(frozen=True)
class Mistake:
    """What is wrong in a text, and where: the line and the column begin at 0."""

    line: int
    column: int
    length: int
    message: str


_YES_NO = ("true", "false")
_TIMES = ("HOUR", "DAY", "MONTH", "YEAR")
_DATE = {name: Key() for name in ("year", "month", "day", "hour", "minute", "second")}
_CONNECTION = Key("the id of a connection, or a secret URI")
_PARTITIONING = Key(
    "how the table is partitioned",
    {
        "type": Key(values=("time",)),
        "field": Key("the column with the time"),
        "granularity": Key(values=_TIMES),
    },
)
_SPARK = {
    "type": Key("what moves the data", values=("pandas", "spark")),
    "runner": Key("where Spark runs, over the environment's"),
    "options": Key("the options of the runner"),
    "packages": Key("Maven packages, such as the JDBC driver"),
    "jar_file_uris": Key("more JAR files"),
    "properties": Key("Spark properties"),
    "main_file_uri": Key("a Spark job of your own"),
}


def _pipeline() -> Key:
    keys = {
        "id": Key("the name of the pipeline, in the orchestrator too"),
        "description": Key("what it does"),
        "tags": Key("words to find it by"),
        "schedule": Key(
            "when it runs: a cron expression, @daily or null",
            values=('"@hourly"', '"@daily"', '"@weekly"', '"@monthly"', "null"),
        ),
        "timezone": Key("of the schedule, such as America/Sao_Paulo"),
        "start_date": Key("the first day", _DATE),
        "end_date": Key("the last day", _DATE),
        "max_active_runs": Key("runs at the same time"),
        "retries": Key("attempts after a task fails"),
        "retry_delay": Key("seconds between the attempts"),
        "split_by_movement": Key("one workflow for each movement", values=_YES_NO),
    }
    keys |= {name: Key(f"settings of {name} only") for name in orchestrators()}
    return Key("its id, schedule and dates", keys)


def _source(*names: str) -> Key:
    keys = {
        "type": Key("the kind of source, such as mysql"),
        "name": Key("its name, part of the names of the raw tables"),
        "connection": _CONNECTION,
    }
    return Key("where the data comes from", {name: keys[name] for name in names})


_INGESTION_MOVEMENT = {
    "name": Key("the name of the table"),
    "extraction_query": Key("the query that reads the source"),
    "extract_connection_id": Key("the connection of the storage"),
    "data_partitioning": Key(
        "where the files and the rows of a run go",
        {
            "storage_partition_schema": Key("the folder of the files"),
            "destination_partition": Key("the partition of the raw table"),
        },
    ),
    "raw_table_definition": Key("the file with the columns of the raw table"),
}
_COLUMN_NAMES = Key("names of columns")
_MODEL = {
    "updated_at": Key("the column with the time of each version of a row"),
    "table_definitions": Key("the folder with the definitions of the raw tables"),
    "prefix": Key("how the names of the tables begin"),
    "dataset": Key("the dataset of the tables, over the environment's"),
}
_MODEL_COLUMNS = Key("new name: table.column, or {sql: an expression}")
#: Type of pipeline -> its keys that not every type has.
_TYPES: dict[str, dict[str, Key]] = {
    "rdbms_ingestion": {
        "source": _source("type", "name", "connection"),
        "engine": Key("pandas, or spark with its settings", _SPARK),
        "movements": Key(
            "one for each table",
            {
                **_INGESTION_MOVEMENT,
                "descriptions": Key(
                    "where the missing descriptions come from",
                    values=("definition", "source"),
                ),
            },
        ),
    },
    "bigquery_ingestion": {
        "source": _source("type", "name"),
        "movements": Key("one for each table", _INGESTION_MOVEMENT),
    },
    "dbt_transformation": {
        "movements": Key(
            "one for each dbt project",
            {
                "name": Key(),
                "dbt_run_parameters": Key(
                    "the options of dbt run",
                    {
                        "dir": Key("the folder of the dbt project"),
                        "profiles_dir": Key("the folder of profiles.yml"),
                        "target": Key("the target of the profile"),
                        "vars": Key("variables of dbt"),
                        "select": Key("only these models"),
                        "exclude": Key("not these models"),
                        "full_refresh": Key("rebuild incremental", values=_YES_NO),
                        "warn_error": Key("a warning is an error", values=_YES_NO),
                        "verbose": Key("log the output", values=_YES_NO),
                        "dbt_bin": Key("the dbt command"),
                    },
                ),
            },
        )
    },
    "sql_transformation": {
        "movements": Key(
            "one for each table",
            {
                "name": Key("the name of the movement"),
                "query": Key("the SELECT that makes the table"),
                "query_file": Key("a file with the SELECT"),
                "destination_table": Key("dataset.table"),
                "partitioning": _PARTITIONING,
                "depends_on": Key("movements that run before, if the SQL hides them"),
            },
        )
    },
    "data_vault": {
        **_MODEL,
        "sources": Key(
            "the raw tables, and the business keys that each one has",
            {
                "keys": Key("business key: column"),
                "updated_at": _MODEL["updated_at"],
            },
            by_name=True,
        ),
        "links": Key(
            "how the keys relate",
            {
                "from": Key("a source"),
                "keys": Key("two business keys or more"),
                "driving": Key("the keys that have one of the others at a time"),
            },
            by_name=True,
        ),
        "satellites": Key(
            "what a source says about a key, with its history",
            {
                "from": Key("a source"),
                "key": Key("the business key that it describes"),
                "link": Key("or the link that it describes"),
                "columns": _COLUMN_NAMES,
                "references": Key("column: reference table"),
            },
            by_name=True,
        ),
        "reference_tables": Key(
            "codes as they are now, without history",
            {
                "from": Key("a source"),
                "key": Key("the column with the code"),
                "columns": _COLUMN_NAMES,
                "references": Key("column: reference table"),
            },
            by_name=True,
        ),
    },
    "dimensional_model": {
        **_MODEL,
        "data_vault": Key("the file of the data vault to read, in place of sources"),
        "sources": Key(
            "the raw tables, and their keys",
            {
                "table": Key("the raw table"),
                "key": Key("the column of its key"),
                "references": Key("column: source"),
                "updated_at": _MODEL["updated_at"],
            },
            by_name=True,
        ),
        "dimensions": Key(
            "who, what, where and when",
            {
                "from": Key("the source with a row for each one"),
                "key": Key("the business key, over a data vault"),
                "through": Key("links to follow, over a data vault"),
                "columns": _MODEL_COLUMNS,
            },
            by_name=True,
        ),
        "facts": Key(
            "what happens, and its numbers",
            {
                "from": Key("the source with a row for each one"),
                "key": Key("the business key, over a data vault"),
                "through": Key("links to follow, over a data vault"),
                "dimensions": Key("the dimensions of the fact"),
                "keys": Key("business keys to keep, over a data vault"),
                "columns": _MODEL_COLUMNS,
                "where": Key("only these rows, as SQL"),
            },
            by_name=True,
        ),
    },
    "synthetic_to_rdbms": {
        "target": Key(
            "the database that gets the rows",
            {
                "type": Key("the kind of database, such as mysql"),
                "name": Key("the database, when the connection names none"),
                "connection": _CONNECTION,
            },
        ),
        "generator": Key(
            "what the values follow from",
            {
                "seed": Key("the same seed gives the same data"),
                "locale": Key("of the faker values, such as pt_BR"),
            },
        ),
        "movements": Key(
            "one for each table",
            {
                "name": Key("the name of the table"),
                "description": Key("the comment of the table"),
                "primary_key": _COLUMN_NAMES,
                "foreign_keys": Key(
                    "the columns that refer to another movement",
                    {
                        "columns": _COLUMN_NAMES,
                        "references": Key(
                            "", {"movement": Key(), "columns": _COLUMN_NAMES}
                        ),
                    },
                ),
                "rows": Key("fixed rows, or {file: rows.csv}"),
                "volume": Key("how many rows"),
                "columns": Key(
                    "the columns, and what makes their values",
                    {
                        "name": Key(),
                        "type": Key("an ISO SQL type, such as VARCHAR(50)"),
                        "description": Key("the comment of the column"),
                        "null_fraction": Key("how many are null, from 0 to 1"),
                        "generator": Key("such as {sequence: {}} or {faker: ...}"),
                    },
                ),
                "updates": Key("the rows that change in each run"),
                "soft_deletes": Key("the rows that are marked as deleted"),
            },
        ),
    },
}
_REVERSE_ETL_MOVEMENT = {
    "name": Key("the name of the movement"),
    "reverse_etl_query": Key("the query of the rows to send"),
    "reverse_etl_dataset_partition_type": Key("of its table", values=_TIMES),
    "reverse_etl_dataset_partition_field": Key("the column with the time"),
    "extraction_query_from_temp": Key("the query of what goes in the file"),
    "destination_type": Key("where it goes, such as mysql or gcs"),
    "destination_connection_id": _CONNECTION,
    "destination_uri": Key("the table, or the path of the file"),
    "output_config": Key(
        "the file",
        {
            "format": Key(values=("csv", "parquet")),
            "file_name": Key(),
            "field_delimiter": Key("of a CSV"),
            "print_header": Key("of a CSV", values=_YES_NO),
            "compression": Key(
                "of a Parquet", values=("SNAPPY", "GZIP", "ZSTD", "NONE")
            ),
        },
    ),
    "batch_size": Key("rows to write at a time"),
}
for _name in ("reverse_etl_warehouse_to_rdbms", "reverse_etl_warehouse_to_storage"):
    _TYPES[_name] = {
        "engine": Key(
            "pandas, or spark with its settings",
            {**_SPARK, "write_partitions": Key("JDBC connections at the same time")},
        ),
        "movements": Key("one for each table or file", _REVERSE_ETL_MOVEMENT),
    }
#: The keys of Debussy 1.x. They load with a warning, so they are not mistakes here.
_OLD = frozenset(
    (
        *("dag_parameters", "description", "ingestion_parameters"),
        *("extraction_movements", "transformation_parameters", "extraction_engine"),
        *("load_engine", "spark_config", "dataproc_config"),
        *("dataproc_serverless_config", "source_type", "source_name"),
        *("source_connection", "secret_manager_uri", "gcs_partition_schema"),
        *("models", "data", "schema"),
    )
)


def pipeline_keys(composition_type: str | None) -> Key:
    """The keys of a pipeline of the type, or the shared ones of an unknown type."""
    shared = {
        COMPOSITION_TYPE_KEY: Key(
            "the type of the pipeline", values=tuple(sorted(composition_types()))
        ),
        "name": Key("the name of the pipeline"),
        "pipeline": _pipeline(),
        "os_env_prefix": Key("of the variables with the window of a run"),
    }
    return Key(keys={**shared, **_TYPES.get(composition_type or "", {})})


def key_at(path: Sequence[str], root: Key) -> Key | None:
    """What may be in the value of the key at ``path``, or ``None`` when it is free."""
    found = root
    for name in path:
        if found.keys is None:
            return None
        if found.by_name:
            found = Key(found.about, found.keys)
        elif name in found.keys:
            found = found.keys[name]
        else:
            return None
    return found


def syntax_mistake(text: str) -> Mistake | None:
    """Why ``text`` is not YAML, or ``None``."""
    try:
        for _ in yaml.parse(text, yaml.SafeLoader):
            pass
    except yaml.MarkedYAMLError as error:
        mark = error.problem_mark or error.context_mark
        why = error.problem or error.context or "this is not YAML"
        line, column = (mark.line, mark.column) if mark else (0, 0)
        return Mistake(line, column, 1, f"{why[:1].upper()}{why[1:]}")
    except ReaderError as error:
        line = text.count("\n", 0, error.position)
        return Mistake(line, 0, 1, "A character that YAML does not have")
    return None


def mistakes(text: str) -> list[Mistake]:
    """What is wrong in the text of a pipeline: its YAML, or keys that do not exist."""
    if found := syntax_mistake(text):
        return [found]
    try:
        root = yaml.compose(text, yaml.SafeLoader)
    except yaml.YAMLError:  # more than one document, or an alias of nothing
        return []
    if not isinstance(root, yaml.MappingNode):
        return []
    kind = next(
        (v.value for k, v in root.value if k.value == COMPOSITION_TYPE_KEY), None
    )
    if kind not in _TYPES:  # a type of another package has keys of its own
        return []
    return list(_unknown(root, pipeline_keys(kind), ""))


def _unknown(node: yaml.Node, known: Key, where: str) -> Iterator[Mistake]:
    if known.keys is None:
        return
    if isinstance(node, yaml.SequenceNode):
        for item in node.value:
            yield from _unknown(item, known, where)
    elif isinstance(node, yaml.MappingNode):
        for key, value in node.value:
            name = str(key.value)
            if known.by_name:
                yield from _unknown(value, Key(keys=known.keys), name)
            elif name in known.keys:
                yield from _unknown(value, known.keys[name], name)
            elif name not in _OLD and name != "<<":
                start = key.start_mark
                yield Mistake(
                    start.line,
                    start.column,
                    len(name),
                    _message(name, known.keys, where),
                )


def _message(name: str, known: Mapping[str, Key], where: str) -> str:
    place = f"of {where}" if where else "of this type of pipeline"
    close = difflib.get_close_matches(name, known, n=1)
    hint = f". Did you mean {close[0]}?" if close else ""
    return f"{name} is not a key {place}{hint}"
