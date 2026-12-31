"""Run the flows of the testing guide (docs/testing.md) for each combination
of source, warehouse, engine and orchestrator, against real databases, and
check the results.

Not a pytest module: run it from the repository with the Python of the venv
where Debussy is installed (the guide's ``debussy`` venv)::

    python tests/e2e/matrix.py --config ~/.debussy-e2e.toml --list
    python tests/e2e/matrix.py --config ~/.debussy-e2e.toml --only source=ingres,warehouse=actian
    python tests/e2e/matrix.py --config ~/.debussy-e2e.toml --dry-run
    python tests/e2e/matrix.py --config ~/.debussy-e2e.toml --rerun-failed

A case is one flow on one combination:

* ``ingestion``: source (``sqlite``, ``ingres``) -> storage -> warehouse
  (``duckdb``, ``bigquery``, ``actian``), with the ``pandas`` or ``spark``
  engine (local runner), on the ``local`` or ``airflow`` orchestrator. Each
  case loads its own raw table, ``<source>_sakila_e2e_<engine>_<orchestrator>``,
  so cases never overwrite each other's results.
* ``reverse_etl``: warehouse -> storage -> SQLite, with the ``pandas`` or
  ``spark`` load engine, on either orchestrator. It reads the raw table of the
  SQLite ingestion case of the same warehouse, engine and orchestrator, which
  runs first (``--only`` adds it): a filter such as ``engine=spark`` runs no
  case of another engine or orchestrator.
* ``sql_transformation``: the retail examples in a row, on every warehouse and either
  orchestrator: two days of synthetic data and of their ingestion, then the star schema and the
  sales by month.
  Its cases are in the ``pandas`` shard.
* ``data_vault``: the sakila data vault, then the star schema that reads it, on DuckDB and
  either orchestrator, from the rows of the example's ``raw_sample.sql``. It uses no engine:
  its cases are in the ``pandas`` shard.
* ``data_generation``: synthetic data -> SQLite, on either orchestrator. It uses no
  warehouse or engine: its cases run with the ``duckdb`` environment, in the ``pandas``
  shard.

Each case writes its pipeline YAML under ``<home>/pipelines/tests/e2e/<case>/``
(the guide's Airflow loader reads it from there), runs it, then checks:

* ingestion: the raw table has the source's rows for the window, each with a
  ``_hash_key``; and every case of the same source got the same hash keys;
* reverse ETL: the SQLite destination has one row per actor of the raw table;
* SQL transformation: after two runs of the star schema, the sales, their amount and the
  customers are the ones of the source, which changed on the second day;
* data vault: the star schema has the films and the rentals that the three
  databases give together;
* data generation: two runs of the same day leave the rows of that day once, with no
  foreign key broken; and both orchestrators wrote the same rows.

The settings come from a TOML file kept outside the repository (``--config``,
default ``~/.debussy-e2e.toml``)::

    home = "~/Documents/Workspace/debussy/.debussy"   # the guide's $D
    venv_local = "~/Documents/Workspace/debussy/.venvs/debussy"
    venv_airflow = "~/Documents/Workspace/debussy/.venvs/debussy-airflow"

    [sources.ingres]
    connection_variable = "INGRES_SAKILA_CONNECTION"  # holds the JSON

    [warehouses.duckdb]                                # no settings needed

    [warehouses.bigquery]
    env = "~/path/to/env-gcp.yaml"
    airflow_connections = ["GOOGLE_CLOUD_DEBUSSY"]     # AIRFLOW_CONN_<x> must be set

    [warehouses.actian]
    env = "~/Documents/Workspace/debussy/.debussy/env-actian.yaml"
    connection_variables = ["DEBUSSY__CONNECTION__ACTIAN_WAREHOUSE"]
    airflow_connections = ["GOOGLE_CLOUD_DEBUSSY"]

The Spark cases need ``engines.spark`` (with its ``staging_bucket``) in the
warehouse's environment file; without it, ``--list`` shows them skipped.

A source or warehouse missing from the file is skipped, so the warehouses
that cost money run only when listed. SQLite needs no settings: the script
keeps its own copy of ``sakila.db`` and the reverse ETL destination under
``<home>/e2e/sources``, and DuckDB its own file and storage under
``<home>/e2e``, so your other tests' files are not touched.

Credentials stay in your shell: the script checks that the variables it needs
are set, never reads or prints their values, and passes your environment on
to each run. Airflow cases need the guide's section 4.1 done once (the
``debussy_tests.py`` loader in ``$AIRFLOW_HOME/dags``), or ``--setup-airflow``,
which does the same in ``<home>/airflow`` (CI runs every SQLite and DuckDB
case this way, with ``--strict``).

Each run writes one log per case and ``summary.json`` under
``<home>/e2e/runs/<timestamp>/``; ``--rerun-failed`` reruns what failed in the
latest one.
"""

from __future__ import annotations

import argparse
import hashlib
import itertools
import json
import os
import re
import shlex
import shutil
import sqlite3
import subprocess
import sys
import time
import tomllib
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path

from debussy.pipeline.reverse_etl.motif.spark_storage_to_rdbms import (
    STAGING_PREFIX_LENGTH as STAGING_PREFIX,
)

REPO = Path(__file__).resolve().parents[2]
EXAMPLES = REPO / "examples"

SOURCES = ("sqlite", "ingres")
WAREHOUSES = ("duckdb", "bigquery", "actian")
ENGINES = ("pandas", "spark")
ORCHESTRATORS = ("local", "airflow")
FLOWS = (
    "ingestion",
    "reverse_etl",
    "sql_transformation",
    "data_vault",
    "data_generation",
)
AXES = ("flow", "source", "warehouse", "engine", "orchestrator")

#: The rows of sakila.sql in the window 2006-02-15 (both sources).
EXPECTED_ROWS = 5
INGESTION_DATES = ("2006-02-15", "2006-02-16")
REVERSE_ETL_DATE = "2022-01-01"
GENERATION_DATES = ("2026-01-01", "2026-01-02")
NEXT_DATES = ("2026-01-02", "2026-01-03")


@dataclass(frozen=True)
class Case:
    flow: str
    warehouse: str
    engine: str
    orchestrator: str
    source: str = "sqlite"

    @property
    def id(self) -> str:
        """``e2e_<orchestrator>_<engine>_<flow>_<from>_<to>``, in the
        direction of the data: ``..._ingestion_sqlite_duckdb``,
        ``..._reverse_etl_duckdb_sqlite``."""
        if self.flow == "data_generation":
            ends = ["sqlite"]
        elif self.flow == "ingestion":
            ends = [self.source, self.warehouse]
        elif self.flow in CHAINS:
            ends = [self.warehouse]
        else:
            ends = [self.warehouse, "sqlite"]
        return "_".join(["e2e", self.orchestrator, self.engine, self.flow, *ends])

    @property
    def movement(self) -> str:
        return f"e2e_{self.engine}_{self.orchestrator}"

    @property
    def raw_table(self) -> str:
        """The ingestion's raw table: ``<source type>_<source name>_<movement>``."""
        return f"{self.source}_sakila_{self.movement}"

    def value(self, axis: str) -> str:
        return getattr(self, axis)


def all_cases() -> list[Case]:
    """Every case, in the order they run: by orchestrator (local first),
    engine, flow, source and warehouse, as their ids read."""
    cases = []
    for orchestrator, engine in itertools.product(ORCHESTRATORS, ENGINES):
        cases += [
            Case("ingestion", warehouse, engine, orchestrator, source)
            for source, warehouse in itertools.product(SOURCES, WAREHOUSES)
        ]
        cases += [
            Case("reverse_etl", warehouse, engine, orchestrator)
            for warehouse in WAREHOUSES
        ]
        if engine == "pandas":
            cases += [
                Case("sql_transformation", warehouse, engine, orchestrator)
                for warehouse in WAREHOUSES
            ]
            cases.append(Case("data_vault", "duckdb", engine, orchestrator))
            cases.append(Case("data_generation", "duckdb", engine, orchestrator))
    return cases


def dependency(case: Case) -> Case | None:
    """The ingestion a reverse ETL case reads from."""
    if case.flow != "reverse_etl":
        return None
    return Case("ingestion", case.warehouse, case.engine, case.orchestrator, "sqlite")


def parse_filter(text: str | None) -> dict[str, set[str]]:
    """``source=ingres,warehouse=actian+duckdb`` -> {axis: values}."""
    if not text:
        return {}
    wanted: dict[str, set[str]] = {}
    for part in text.split(","):
        axis, _, values = part.partition("=")
        axis = axis.strip()
        if axis not in AXES or not values:
            raise SystemExit(f"--only: expected <axis>=<value>, axes {AXES}: {part!r}")
        wanted.setdefault(axis, set()).update(v.strip() for v in values.split("+"))
    return wanted


def select(cases: list[Case], wanted: dict[str, set[str]]) -> list[Case]:
    chosen = [
        case
        for case in cases
        if all(case.value(axis) in values for axis, values in wanted.items())
        and not (case.flow != "ingestion" and "source" in wanted)
    ]
    needed = [d for case in chosen if (d := dependency(case)) and d not in chosen]
    # Such a case reads an ingestion that must run before it.
    return list(dict.fromkeys(needed + chosen))


@dataclass
class Settings:
    home: Path
    venv_local: Path
    venv_airflow: Path | None
    sources: dict
    warehouses: dict

    @classmethod
    def load(cls, path: Path) -> Settings:
        if not path.exists():
            raise SystemExit(
                f"No settings file {path}: write one (see this script's docstring)"
            )
        data = tomllib.loads(path.read_text())

        def folder(key):
            return Path(os.path.expanduser(data[key])) if data.get(key) else None

        if not data.get("home") or not data.get("venv_local"):
            raise SystemExit(f"{path}: home and venv_local are required")
        sources = {"sqlite": {}, **data.get("sources", {})}
        return cls(
            folder("home"),
            folder("venv_local"),
            folder("venv_airflow"),
            sources,
            data.get("warehouses", {}),
        )

    @property
    def e2e(self) -> Path:
        return self.home / "e2e"

    @property
    def sakila(self) -> Path:
        return self.e2e / "sources" / "sakila.db"

    @property
    def destination(self) -> Path:
        return self.e2e / "sources" / "reverse_etl.db"

    def retail(self, case: Case) -> Path:
        """The database that a case with synthetic data writes."""
        name = "_".join(["retail", *case.id.split("_")[1:]])
        return self.e2e / "sources" / f"{name}.db"

    @property
    def duckdb_file(self) -> Path:
        return self.e2e / "warehouse.duckdb"

    @property
    def storage_root(self) -> Path:
        return self.e2e / "storage"

    @property
    def airflow_home(self) -> Path:
        return self.home / "airflow"

    def env_file(self, warehouse: str) -> Path:
        if warehouse == "duckdb":
            return self.e2e / "environment-duckdb.yaml"
        return Path(os.path.expanduser(self.warehouses[warehouse]["env"]))

    def tool(self, venv: Path, name: str) -> str:
        return str(venv / "bin" / name)


def _has_spark_engine(env_file: Path) -> bool:
    """Whether the environment declares ``engines.spark``, which every Spark
    case needs (its staging bucket holds the job's credentials)."""
    import yaml

    environment = yaml.safe_load(env_file.read_text()) or {}
    engines = environment.get("engines") or {}
    return isinstance(engines, dict) and "spark" in engines


def skip_reason(case: Case, settings: Settings) -> str | None:
    """Why ``case`` cannot run here, or ``None``."""
    if case.source not in settings.sources:
        return f"source {case.source} not in the settings file"
    if case.warehouse not in settings.warehouses:
        return f"warehouse {case.warehouse} not in the settings file"
    source = settings.sources[case.source]
    warehouse = settings.warehouses[case.warehouse]
    variables = list(warehouse.get("connection_variables", []))
    if case.flow == "ingestion" and source.get("connection_variable"):
        variables.append(source["connection_variable"])
    if case.orchestrator == "airflow":
        if settings.venv_airflow is None:
            return "no venv_airflow in the settings file"
        if not (settings.airflow_home / "dags" / "debussy_tests.py").exists():
            return "no Airflow loader: run the testing guide's section 4.1 once"
        variables += [
            f"AIRFLOW_CONN_{c}" for c in warehouse.get("airflow_connections", [])
        ]
    missing = [name for name in variables if name not in os.environ]
    if missing:
        return f"not set: {', '.join(missing)}"
    if case.warehouse != "duckdb":
        env_file = settings.env_file(case.warehouse)
        if not env_file.exists():
            return f"no environment file {env_file}"
        if case.engine == "spark" and not _has_spark_engine(env_file):
            return (
                f"{env_file} has no engines.spark (staging_bucket): "
                "the Spark cases need it (docs/local.md, the Spark engine)"
            )
    if case.engine == "spark" and shutil.which("java") is None:
        return "no java on PATH (the Spark engine needs Java 17 or 21)"
    return None


# --- Pipelines ----------------------------------------------------------------


def _dates(start: str) -> dict:
    year, month, day = (int(part) for part in start.split("-"))
    return {"year": year, "month": month, "day": day}


#: The example each case runs: (source, engine) for an ingestion (any
#: warehouse: the environment picks it), (warehouse, engine) for a reverse ETL.
INGESTION_EXAMPLES = {
    ("sqlite", "pandas"): "data_ingestion/sqlite_sakila_ingestion/composition.yaml",
    (
        "sqlite",
        "spark",
    ): "data_ingestion/sqlite_sakila_ingestion/composition_spark.yaml",
    ("ingres", "pandas"): "data_ingestion/ingres_sakila_ingestion/composition.yaml",
    (
        "ingres",
        "spark",
    ): "data_ingestion/ingres_sakila_ingestion/composition_spark.yaml",
}
REVERSE_ETL_EXAMPLES = {
    ("duckdb", "pandas"): "reverse_etl/duckdb_to_sqlite/composition.yaml",
    ("duckdb", "spark"): "reverse_etl/duckdb_to_sqlite_spark/composition.yaml",
    ("bigquery", "pandas"): "reverse_etl/bigquery_to_sqlite/composition.yaml",
    ("bigquery", "spark"): "reverse_etl/bigquery_to_sqlite_spark/composition.yaml",
    ("actian", "pandas"): "reverse_etl/actian_to_sqlite/composition.yaml",
    ("actian", "spark"): "reverse_etl/actian_to_sqlite_spark/composition.yaml",
}
GENERATION_EXAMPLE = "data_generation/sqlite_retail_generation/composition.yaml"
RETAIL_INGESTION = "data_ingestion/sqlite_retail_ingestion/composition.yaml"
RETAIL_STAR = "data_transformation/retail_star_schema/composition.yaml"
RETAIL_MONTHLY = "data_transformation/retail_monthly_sales/composition.yaml"
SAKILA_VAULT = "sakila_company/data_transformation/sakila_data_vault/composition.yaml"
SAKILA_STAR = "sakila_company/data_transformation/sakila_star_schema/composition.yaml"
#: The raw tables that the data vault reads.
RAW_SAMPLE = "sakila_company/data_transformation/sakila_data_vault/raw_sample.sql"
#: The flows that run several examples in a row -> each one, with its data interval.
CHAINS = {
    "sql_transformation": (
        (GENERATION_EXAMPLE, GENERATION_DATES),
        (RETAIL_INGESTION, GENERATION_DATES),
        (GENERATION_EXAMPLE, NEXT_DATES),
        (RETAIL_INGESTION, NEXT_DATES),
        (RETAIL_STAR, NEXT_DATES),
        (RETAIL_STAR, NEXT_DATES),
        (RETAIL_MONTHLY, NEXT_DATES),
    ),
    "data_vault": (
        (SAKILA_VAULT, NEXT_DATES),
        (SAKILA_STAR, NEXT_DATES),
    ),
}
#: The raw table the reverse ETL examples read (the SQLite ingestion's).
EXAMPLE_RAW_TABLE = "sqlite_sakila_film_actor"
#: The connections the examples name: the SQLite source (a variable) and the
#: reverse ETL destination (a connection id).
SQLITE_SOURCE_VARIABLE = "SQLITE_SAKILA_CONNECTION"
DESTINATION_CONNECTION = "sqlite_reverse_etl"
#: The connections of the retail examples (variables): the generation's, the ingestion's.
RETAIL_VARIABLE = "RETAIL_WRITE_CONNECTION"
RETAIL_READ_VARIABLE = "RETAIL_CONNECTION"


class ExampleChanged(Exception):
    """An example no longer has what the script replaces in it."""


def example_file(case: Case) -> Path:
    if case.flow == "data_generation":
        return EXAMPLES / GENERATION_EXAMPLE
    if case.flow == "ingestion":
        return EXAMPLES / INGESTION_EXAMPLES[case.source, case.engine]
    return EXAMPLES / REVERSE_ETL_EXAMPLES[case.warehouse, case.engine]


def examples_of(case: Case) -> list[Path]:
    """The examples a case runs, once each."""
    if case.flow in CHAINS:
        names = dict.fromkeys(example for example, _ in CHAINS[case.flow])
        return [EXAMPLES / name for name in names]
    return [example_file(case)]


def _replace(text: str, old: str, new: str, example: Path, where: str) -> str:
    """``text`` with ``old`` replaced; an error naming the example when
    ``old`` is not there, so a changed example fails its cases instead of
    running something else."""
    if old not in text:
        raise ExampleChanged(
            f"{example.relative_to(REPO)}: {where} has no {old!r} any more; "
            "update tests/e2e/matrix.py"
        )
    return text.replace(old, new)


def _load_example(case: Case) -> tuple[Path, dict, str]:
    """The case's example, renamed to the case; with its path and its own
    name."""
    import yaml

    path = example_file(case)
    pipeline = yaml.safe_load(path.read_text())
    if case.flow != "data_generation" and len(pipeline.get("movements", [])) != 1:
        raise ExampleChanged(
            f"{path.relative_to(REPO)}: the script expects one movement"
        )
    name = pipeline["name"]
    pipeline["name"] = case.id
    pipeline["pipeline"]["id"] = case.id
    pipeline["pipeline"]["description"] = (
        f"End-to-end test {case.id}: {path.relative_to(REPO)} (tests/e2e/matrix.py)."
    )
    pipeline["pipeline"]["tags"] = [*pipeline["pipeline"].get("tags", []), "e2e"]
    return path, pipeline, name


def ingestion_pipeline(case: Case, settings: Settings) -> dict:
    """The case's ingestion example with names of its own: the pipeline, the
    variables' prefix, the movement (so the raw table) and the path of the
    table schema; the source connection of Ingres from the settings."""
    path, pipeline, _ = _load_example(case)
    old_prefix = pipeline["os_env_prefix"]
    prefix = case.id.upper()
    pipeline["os_env_prefix"] = prefix
    if case.source == "ingres":
        connection = settings.sources["ingres"]["connection_variable"]
        pipeline["source"]["connection"] = f"env:{connection}"
    (movement,) = pipeline["movements"]
    movement["name"] = case.movement
    movement["extraction_query"] = _replace(
        movement["extraction_query"],
        f"${{{old_prefix}_",
        f"${{{prefix}_",
        path,
        "extraction_query",
    )
    partitioning = movement["data_partitioning"]
    for key, value in partitioning.items():
        if isinstance(value, str) and f"${{{old_prefix}_" in value:
            partitioning[key] = value.replace(f"${{{old_prefix}_", f"${{{prefix}_")
    if case.warehouse == "actian":
        partitioning["storage_partition_schema"] = path_safe_partitions(
            partitioning["storage_partition_schema"], prefix, path
        )
    movement["raw_table_definition"] = _replace(
        movement["raw_table_definition"],
        "${DEBUSSY__PIPELINE_FOLDER}",
        str(path.parent),
        path,
        "raw_table_definition",
    )
    return pipeline


#: The timestamp format of the examples' raw vault folders, and the one the
#: Actian warehouse can read (Hadoop takes no ``:`` or space in a path).
DEFAULT_TIMESTAMP = "%Y-%m-%d %H:%M:%S"
PATH_SAFE_TIMESTAMP = "%Y-%m-%dT%H-%M-%S"


def path_safe_partitions(schema: str, prefix: str, example: Path) -> str:
    """The raw vault folders of ``schema`` with timestamps Actian can read, as
    docs/local.md ("The Actian warehouse") tells to write them."""
    for bound in ("START", "END"):
        schema = schema.replace(
            f"${{{prefix}_WINDOW_{bound}}}",
            f"data_interval_{bound.lower()}.strftime('{PATH_SAFE_TIMESTAMP}')",
        )
    return _replace(
        schema,
        DEFAULT_TIMESTAMP,
        PATH_SAFE_TIMESTAMP,
        example,
        "storage_partition_schema",
    )


def destination_table(case: Case) -> str:
    return f"films_per_actor_{case.engine}_{case.orchestrator}_{case.warehouse}"


def create_destination(case: Case, settings: Settings) -> None:
    """The destination table with a primary key, as a reverse ETL table
    should have: the second run upserts the same rows instead of adding them
    again (a table without a key gets plain inserts)."""
    settings.destination.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(settings.destination) as connection:
        connection.execute(
            f"CREATE TABLE IF NOT EXISTS {destination_table(case)} ("
            "actor_id INTEGER NOT NULL, films INTEGER, "
            "execution_date TIMESTAMP NOT NULL, "
            "PRIMARY KEY (actor_id, execution_date))"
        )


def reverse_etl_pipeline(case: Case, settings: Settings) -> dict:
    """The case's reverse ETL example with names of its own: the pipeline
    (so its reverse ETL table), the raw table it reads (the ingestion it
    depends on), the exported file and the destination table."""
    path, pipeline, old_name = _load_example(case)
    (movement,) = pipeline["movements"]
    movement["reverse_etl_query"] = _replace(
        movement["reverse_etl_query"],
        f".{EXAMPLE_RAW_TABLE} ",
        f".{dependency(case).raw_table} ",
        path,
        "reverse_etl_query",
    )
    read = movement["extraction_query_from_temp"]
    if "{reverse_etl_table_uri}" not in read:
        movement["extraction_query_from_temp"] = _replace(
            read,
            f"{old_name}_{movement['name']}",
            f"{case.id}_{movement['name']}",
            path,
            "extraction_query_from_temp",
        )
    output = movement["output_config"]
    output["file_name"] = f"{case.id}_{output['file_name']}"
    movement["destination_uri"] = f"reverse_etl.{destination_table(case)}"
    if movement["destination_connection_id"] != DESTINATION_CONNECTION:
        raise ExampleChanged(
            f"{path.relative_to(REPO)}: destination_connection_id is not "
            f"{DESTINATION_CONNECTION}"
        )
    return pipeline


def chain_folder(case: Case, settings: Settings, example: str) -> Path:
    """The folder of one pipeline of a case that runs several."""
    return pipeline_file(case, settings).parent / Path(example).parent.name


def chain_id(case: Case, example: str) -> str:
    return f"{case.id}_{Path(example).parent.name}"


def chain_pipeline(case: Case, example: str) -> str:
    """One example of a case that runs several, in YAML, with an id and tables of its
    own. Its SQL files go in the pipeline."""
    import yaml

    path = EXAMPLES / example
    pipeline = yaml.safe_load(path.read_text())
    pipeline["name"] = pipeline["pipeline"]["id"] = chain_id(case, example)
    pipeline["pipeline"]["tags"] = [*pipeline["pipeline"].get("tags", []), "e2e"]
    for movement in pipeline.get("movements", []):
        if "query_file" in movement:
            movement["query"] = (path.parent / movement.pop("query_file")).read_text()
        partitioning = movement.get("data_partitioning")
        if partitioning and case.warehouse == "actian":
            partitioning["storage_partition_schema"] = path_safe_partitions(
                partitioning["storage_partition_schema"],
                pipeline["os_env_prefix"],
                path,
            )
    if example == RETAIL_INGESTION:
        # The source's name is in the names of its raw tables.
        pipeline["source"]["name"] = f"retail_{case.orchestrator}"
    if "prefix" in pipeline:
        pipeline["prefix"] += f"{case.orchestrator}_"
    if "table_definitions" in pipeline:
        folders = pipeline["table_definitions"]
        pipeline["table_definitions"] = [
            str((path.parent / folder).resolve())
            for folder in ([folders] if isinstance(folders, str) else folders)
        ]
    if example == RETAIL_STAR:
        # The names of the raw tables have the source's, and so do their definitions.
        for source in pipeline["sources"].values():
            source["table"] = source["table"].replace(
                "sqlite_retail_", f"sqlite_retail_{case.orchestrator}_"
            )
        del pipeline["table_definitions"]
    text = yaml.safe_dump(pipeline, sort_keys=False, width=1000)
    text = text.replace("${DEBUSSY__PIPELINE_FOLDER}", str(path.parent))
    text = text.replace(".sqlite_retail_", f".sqlite_retail_{case.orchestrator}_")
    return re.sub(
        r"(\$\{DEBUSSY__(?:TRUSTED|REFINED)_DATASET\})\.(retail|sakila)_",
        rf"\1.\2_{case.orchestrator}_",
        text,
    )


def generation_pipeline(case: Case, settings: Settings) -> dict:
    """The data generation example with a name of its own."""
    path, pipeline, _ = _load_example(case)
    if pipeline["target"]["connection"] != f"env:{RETAIL_VARIABLE}":
        raise ExampleChanged(
            f"{path.relative_to(REPO)}: the target's connection is not "
            f"env:{RETAIL_VARIABLE}"
        )
    return pipeline


#: How each flow's pipeline is written.
PIPELINES = {
    "ingestion": ingestion_pipeline,
    "reverse_etl": reverse_etl_pipeline,
    "data_generation": generation_pipeline,
}


def pipeline_file(case: Case, settings: Settings) -> Path:
    return settings.home / "pipelines" / "tests" / "e2e" / case.id / "composition.yaml"


def write_pipelines(case: Case, settings: Settings) -> list[Path]:
    import yaml

    if case.flow in CHAINS:
        examples = dict.fromkeys(example for example, _ in CHAINS[case.flow])
        texts = {
            chain_folder(case, settings, example) / "composition.yaml": chain_pipeline(
                case, example
            )
            for example in examples
        }
    else:
        pipeline = PIPELINES[case.flow](case, settings)
        text = yaml.safe_dump(pipeline, sort_keys=False, width=1000)
        texts = {pipeline_file(case, settings): text}
    header = f"# Written by tests/e2e/matrix.py for case {case.id}: do not edit.\n"
    for path, text in texts.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(header + text)
    return list(texts)


# --- Commands -----------------------------------------------------------------


@dataclass
class Step:
    command: list[str]
    #: Variables the step sets (paths only, never credentials).
    variables: dict[str, str] = field(default_factory=dict)

    def show(self) -> str:
        names = " ".join(
            f"{k}={shlex.quote(v)}" for k, v in sorted(self.variables.items())
        )
        return (names + " " if names else "") + shlex.join(self.command)


def common_variables(settings: Settings) -> dict[str, str]:
    return {
        "DEBUSSY__LOCAL__HOME": str(settings.home / "local"),
        SQLITE_SOURCE_VARIABLE: json.dumps({"path": str(settings.sakila)}),
        f"DEBUSSY__CONNECTION__{DESTINATION_CONNECTION.upper()}": json.dumps(
            {"type": "sqlite", "path": str(settings.sakila)}
        ),
    }


def case_runs(case: Case, settings: Settings) -> list[tuple[Path, str, tuple]]:
    """The runs of a case: the pipeline's file, its id and the data interval, whose start
    is ``None`` where the pipeline does not use it."""
    if case.flow in CHAINS:
        return [
            (
                chain_folder(case, settings, example) / "composition.yaml",
                chain_id(case, example),
                dates,
            )
            for example, dates in CHAINS[case.flow]
        ]
    intervals = {"ingestion": INGESTION_DATES, "data_generation": GENERATION_DATES}
    dates = intervals.get(case.flow, (None, REVERSE_ETL_DATE))
    return [(pipeline_file(case, settings), case.id, dates)] * runs(case)


def steps(case: Case, settings: Settings) -> list[Step]:
    variables = common_variables(settings)
    if case.flow in ("data_generation", "sql_transformation"):
        retail = json.dumps({"path": str(settings.retail(case))})
        variables |= {RETAIL_VARIABLE: retail, RETAIL_READ_VARIABLE: retail}
    env = settings.env_file(case.warehouse)
    if case.orchestrator == "local":
        found = []
        for path, _, (start, end) in case_runs(case, settings):
            command = [
                settings.tool(settings.venv_local, "debussy"),
                "run",
                str(path),
                "--env",
                str(env),
                "--logical-date",
                start or end,
            ]
            if start:
                command += ["--data-interval-end", end]
            if case.warehouse == "duckdb":
                command += [
                    "--storage-root",
                    str(settings.storage_root),
                    "--warehouse",
                    str(settings.duckdb_file),
                ]
            found.append(Step(command, variables))
        return found
    variables |= {
        "AIRFLOW_HOME": str(settings.airflow_home),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "DEBUSSY_TEST_ENV": str(env),
        "DEBUSSY_TEST_PIPELINES": f"tests/e2e/{case.id}",
        f"AIRFLOW_CONN_{DESTINATION_CONNECTION.upper()}": json.dumps(
            {"conn_type": "sqlite", "host": str(settings.sakila)}
        ),
    }
    if case.warehouse == "duckdb":
        variables["DEBUSSY__NOCLOUD__WAREHOUSE"] = str(settings.duckdb_file)
    airflow = settings.tool(settings.venv_airflow, "airflow")
    return [
        Step([airflow, "dags", "reserialize"], variables),
        # A manual run covers the interval before its date: 2006-02-15 -> 16.
        *[
            Step([airflow, "dags", "test", dag_id, end], variables)
            for _, dag_id, (_, end) in case_runs(case, settings)
        ],
    ]


def runs(case: Case) -> int:
    """A reverse ETL runs twice: the second run writes into the table the
    first one created (an upsert where the table has a key). So does a data generation,
    whose second run writes the same rows."""
    return 1 if case.flow == "ingestion" else 2


def run_step(step: Step, log, dry_run: bool) -> bool:
    log.write(f"$ {step.show()}\n")
    log.flush()
    if dry_run:
        return True
    result = subprocess.run(
        step.command,
        cwd=REPO,
        env={**os.environ, **step.variables},
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    log.write(f"[exit {result.returncode}]\n")
    return result.returncode == 0


# --- Preparation --------------------------------------------------------------


def prepare(
    cases: list[Case], settings: Settings, log, dry_run: bool, keep: bool
) -> None:
    """Fresh SQLite source and destination, DuckDB file and storage, the
    Ingres source table, and DuckDB's environment file."""
    if not keep and not dry_run:
        for path in (
            settings.storage_root,
            settings.duckdb_file,
            settings.destination,
            settings.sakila,
            *(settings.retail(case) for case in cases),
        ):
            if path.is_dir():
                shutil.rmtree(path)
            elif path.exists():
                path.unlink()
    if not dry_run:
        settings.sakila.parent.mkdir(parents=True, exist_ok=True)
        if not settings.sakila.exists():
            script = (
                EXAMPLES / "data_ingestion/sqlite_sakila_ingestion/sakila.sql"
            ).read_text()
            with sqlite3.connect(settings.sakila) as connection:
                connection.executescript(script)
    variables = common_variables(settings)
    if any(case.warehouse == "duckdb" for case in cases):
        env = settings.env_file("duckdb")
        command = [
            settings.tool(settings.venv_local, "debussy"),
            "init",
            str(env),
            "--force",
            "--no-input",
            "--set",
            "platform=none",
            "--set",
            f"base={settings.storage_root}",
            "--set",
            "spark=yes",
            "--set",
            "spark_runner=local",
        ]
        if not run_step(Step(command, variables), log, dry_run):
            raise SystemExit(f"debussy init failed: see {log.name}")
    if any(case.flow == "data_vault" for case in cases) and not dry_run:
        import duckdb

        with duckdb.connect(str(settings.duckdb_file)) as connection:
            connection.execute((EXAMPLES / RAW_SAMPLE).read_text())
    if any(case.source == "ingres" and case.flow == "ingestion" for case in cases):
        connection = settings.sources["ingres"]["connection_variable"]
        script = EXAMPLES / "data_ingestion/ingres_sakila_ingestion/create_source.py"
        variables = variables | {"E2E_SOURCE_VARIABLE": connection}
        command = [
            settings.tool(settings.venv_local, "python"),
            "-c",
            "import os, runpy; os.environ['INGRES_SAKILA_CONNECTION'] = "
            "os.environ[os.environ['E2E_SOURCE_VARIABLE']]; "
            f"runpy.run_path({str(script)!r}, run_name='__main__')",
        ]
        if not run_step(Step(command, variables), log, dry_run):
            raise SystemExit(f"Creating the Ingres source table failed: see {log.name}")


#: The Airflow loader of the testing guide's section 4.1: it reads only the
#: folders in ``DEBUSSY_TEST_PIPELINES``, with ``DEBUSSY_TEST_ENV``.
AIRFLOW_LOADER = '''\
"""The pipelines under test. DEBUSSY_TEST_ENV picks the environment and
DEBUSSY_TEST_PIPELINES the folders (relative to this DAGs folder)."""

import os

from debussy.orchestrator.airflow import load_dags

for folder in os.environ["DEBUSSY_TEST_PIPELINES"].split(":"):
    load_dags(globals(), pipelines_dir=folder, environment_file=os.environ["DEBUSSY_TEST_ENV"])
'''


def setup_airflow(settings: Settings, log, dry_run: bool) -> None:
    """The testing guide's section 4.1 in ``<home>/airflow``: the DAGs
    folder with the ``tests`` link to ``<home>/pipelines/tests``, the
    ``.airflowignore``, the loader (an existing one is kept) and the
    metadata database."""
    if settings.venv_airflow is None:
        raise SystemExit("--setup-airflow needs venv_airflow in the settings file")
    dags = settings.airflow_home / "dags"
    if not dry_run:
        dags.mkdir(parents=True, exist_ok=True)
        tests = settings.home / "pipelines" / "tests"
        tests.mkdir(parents=True, exist_ok=True)
        link = dags / "tests"
        if not link.exists():
            link.symlink_to(tests, target_is_directory=True)
        ignore = dags / ".airflowignore"
        lines = ignore.read_text().splitlines() if ignore.exists() else []
        if "tests/" not in lines:
            ignore.write_text("\n".join([*lines, "tests/"]) + "\n")
        loader = dags / "debussy_tests.py"
        if not loader.exists():
            loader.write_text(AIRFLOW_LOADER)
    variables = {
        "AIRFLOW_HOME": str(settings.airflow_home),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
    }
    airflow = settings.tool(settings.venv_airflow, "airflow")
    if not run_step(Step([airflow, "db", "migrate"], variables), log, dry_run):
        raise SystemExit(f"airflow db migrate failed: see {log.name}")


# --- Checks -------------------------------------------------------------------


def _query(case: Case, settings: Settings, sql: str) -> list[tuple]:
    """Rows of ``sql`` on the case's warehouse; ``{raw}`` and ``{refined}`` are the
    schemas of these layers (with their catalog where the warehouse needs one)."""
    from debussy.core.config.environment import ConfigEnvironment

    environment = ConfigEnvironment.load_from_file(
        str(settings.env_file(case.warehouse))
    )
    schemas = {"raw": environment.raw_dataset, "refined": environment.refined_dataset}
    if case.warehouse == "duckdb":
        import duckdb

        with duckdb.connect(str(settings.duckdb_file), read_only=True) as connection:
            return connection.execute(sql.format(**schemas)).fetchall()
    if case.warehouse == "bigquery":
        from google.cloud import bigquery

        from debussy.provider.cloud.gcp.credentials import connection_credentials

        credentials, project = connection_credentials(
            environment.warehouse_connection_id
        )
        client = bigquery.Client(
            project=project or environment.catalog, credentials=credentials
        )
        query = sql.format(
            **{
                layer: f"`{environment.catalog}.{schema}`"
                for layer, schema in schemas.items()
            }
        )
        return [tuple(row.values()) for row in client.query(query).result()]
    from debussy.provider.platform.actian.data_platform import sql as actian

    connection = actian.open_connection(environment.warehouse_connection_id)
    try:
        cursor = connection.cursor()
        owner = actian.owner(environment.warehouse_connection_id)
        cursor.execute(actian.rewrite(sql.format(**schemas), owner))
        return [tuple(row) for row in cursor.fetchall()]
    finally:
        connection.close()


def check_ingestion(case: Case, settings: Settings) -> tuple[bool, str, list]:
    rows = _query(
        case,
        settings,
        f"SELECT actor_id, film_id, _hash_key FROM {{raw}}.{case.raw_table} ORDER BY actor_id, film_id",
    )
    keys = [list(map(str, row)) for row in rows]
    if len(rows) != EXPECTED_ROWS:
        return (
            False,
            f"{len(rows)} rows in {case.raw_table}, expected {EXPECTED_ROWS}",
            keys,
        )
    if any(not row[2] for row in rows):
        return False, f"rows without _hash_key in {case.raw_table}", keys
    return True, f"{len(rows)} rows in {case.raw_table}", keys


def check_reverse_etl(case: Case, settings: Settings) -> tuple[bool, str, list]:
    actors = _query(
        case,
        settings,
        f"SELECT count(DISTINCT actor_id) FROM {{raw}}.{dependency(case).raw_table}",
    )[0][0]
    table = destination_table(case)
    with sqlite3.connect(settings.destination) as connection:
        try:
            count, rows = connection.execute(
                f"SELECT count(DISTINCT actor_id), count(*) FROM {table}"
            ).fetchone()
        except sqlite3.OperationalError as error:
            return False, f"{settings.destination}: {error}", []
        # The Spark load's staging tables (<table>__dby_<id>) are dropped.
        staging = [
            name
            for (name,) in connection.execute("SELECT name FROM sqlite_master")
            if name.startswith(f"{table[:STAGING_PREFIX]}__dby_")
        ]
    if count != actors:
        return False, f"{count} actors in {table}, expected {actors}", []
    if rows != actors:
        return False, f"{rows} rows for {actors} actors in {table}", []
    if staging:
        return False, f"staging tables left: {', '.join(staging)}", []
    return True, f"{rows} rows, {count} actors in {table} after {runs(case)} runs", []


def check_sql_transformation(case: Case, settings: Settings) -> tuple[bool, str, list]:
    """The star schema says what the source does, with the changes of the second day."""
    with sqlite3.connect(settings.retail(case)) as connection:
        expected = [
            connection.execute(sql).fetchall()
            for sql in (
                "SELECT count(*), sum(quantity * price) FROM order_items "
                "JOIN orders USING (order_id) JOIN products USING (product_id) "
                "WHERE status <> 'cancelled'",
                "SELECT segment, count(*), count(deleted_at) FROM customers "
                "GROUP BY segment ORDER BY segment",
            )
        ]
    table = f"{{refined}}.retail_{case.orchestrator}"
    found = [
        _query(case, settings, sql)
        for sql in (
            f"SELECT count(*), sum(amount) FROM {table}_fact_sales",
            "SELECT segment, count(*), sum(1 - is_active) "
            f"FROM {table}_dim_customer GROUP BY segment ORDER BY segment",
        )
    ]
    whole = [
        [
            tuple(v if isinstance(v, str) else round(float(v), 2) for v in row)
            for row in t
        ]
        for t in (*expected, *found)
    ]
    if whole[:2] != whole[2:]:
        return False, f"{whole[2:]}, expected {whole[:2]}", []
    return True, f"{found[0][0][0]} sales, as in the source", []


#: What the star schema has for ``raw_sample.sql``: the last price of a film, the CRM's email
#: over the one of the stores, and the store of a payment, which another system has.
VAULT_ROWS = {
    "SELECT film_id, CAST(rental_rate AS VARCHAR), category FROM {table}_dim_film": [
        (1, "1.990000000", "Documentary"),
        (2, "4.990000000", "Horror"),
        (3, "2.990000000", "Documentary"),
        (4, None, None),
    ],
    "SELECT customer_id, email, emails_differ, country FROM {table}_dim_customer": [
        (1, "mary.smith@example.com", 1, "Japan"),
        (2, "patricia@example.com", 0, "United States"),
        (3, "linda@example.com", 0, None),
    ],
    "SELECT rental_id, customer_id, film_id, store_id, is_returned "
    "FROM {table}_fact_rental": [(1, 1, 1, 1, 1), (2, 2, 3, 2, 0), (3, 3, 2, 1, 0)],
    "SELECT payment_id, rental_id, film_id, store_id, CAST(amount AS VARCHAR) "
    "FROM {table}_fact_payment": [
        (1, 1, 1, 1, "0.990000000"),
        (2, 2, 3, 2, "2.990000000"),
        (3, None, None, None, "1.500000000"),
    ],
}


def check_data_vault(case: Case, settings: Settings) -> tuple[bool, str, list]:
    table = f"{{refined}}.sakila_{case.orchestrator}"
    for query, expected in VAULT_ROWS.items():
        rows = _query(case, settings, f"{query.format(table=table)} ORDER BY 1")
        if rows != expected:
            return False, f"{rows}, expected {expected}", []
    return True, "films, customers, rentals and payments of three systems", []


def check_data_generation(case: Case, settings: Settings) -> tuple[bool, str, list]:
    """The rows the example declares for its first day, whole and related. The last
    value is a hash of each table, which every orchestrator should get."""
    with sqlite3.connect(settings.retail(case)) as connection:
        tables = {
            table: connection.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()
            for table in ("customers", "products", "orders", "order_items")
        }
        broken = connection.execute("PRAGMA foreign_key_check").fetchall()
    counts = {table: len(rows) for table, rows in tables.items()}
    expected = {"customers": 1005, "products": 150, "order_items": 12200}
    if any(counts[table] != rows for table, rows in expected.items()):
        return False, f"{counts}, expected {expected}", []
    if counts["orders"] <= 5000:
        return False, f"no order of the day in {counts['orders']} rows", []
    if broken:
        return False, f"{len(broken)} rows with a broken foreign key", []
    keys = [
        [table, hashlib.sha256(repr(rows).encode()).hexdigest()]
        for table, rows in tables.items()
    ]
    return True, f"{sum(counts.values())} rows after {runs(case)} runs", keys


#: How each flow's result is checked.
CHECKS = {
    "ingestion": check_ingestion,
    "reverse_etl": check_reverse_etl,
    "sql_transformation": check_sql_transformation,
    "data_vault": check_data_vault,
    "data_generation": check_data_generation,
}


# --- Running ------------------------------------------------------------------


@dataclass
class Result:
    case: str
    status: str  # PASS, FAIL, SKIP
    detail: str
    seconds: float = 0.0
    hash_keys: list = field(default_factory=list)
    source: str = ""


#: The end of the skip reason of a case whose source or warehouse the
#: settings file leaves out: not printed, only counted.
NOT_CONFIGURED = "not in the settings file"


def not_configured(result: Result) -> bool:
    """Whether ``result`` was skipped because its source or warehouse is
    left out of the settings file (``source ingres not in the settings
    file``)."""
    return (
        result.status == "SKIP"
        and result.detail.endswith(NOT_CONFIGURED)
        and result.detail.split()[0] in ("source", "warehouse")
    )


def run_case(
    case: Case, settings: Settings, folder: Path, dry_run: bool, results: dict
) -> Result:
    if reason := skip_reason(case, settings):
        return Result(case.id, "SKIP", reason)
    needed = dependency(case)
    if needed and needed.id in results and results[needed.id].status != "PASS":
        return Result(case.id, "SKIP", f"needs {needed.id}, which did not pass")
    started = time.monotonic()
    log_path = folder / f"{case.id}.log"
    with open(log_path, "w") as log:
        try:
            paths = write_pipelines(case, settings)
        except ExampleChanged as error:
            return Result(case.id, "FAIL", str(error))
        for path, example in zip(paths, examples_of(case), strict=True):
            log.write(f"Pipeline: {path} (from {example.relative_to(REPO)})\n")
        if case.flow == "reverse_etl" and not dry_run:
            create_destination(case, settings)
        for step in steps(case, settings):
            if not run_step(step, log, dry_run):
                return Result(
                    case.id,
                    "FAIL",
                    f"run failed: see {log_path}",
                    time.monotonic() - started,
                )
    if dry_run:
        return Result(case.id, "DRY", f"commands in {log_path}")
    try:
        passed, detail, keys = CHECKS[case.flow](case, settings)
    except Exception as error:  # the check names what it could not read
        passed, detail, keys = (
            False,
            f"check failed: {type(error).__name__}: {error}",
            [],
        )
    status = "PASS" if passed else "FAIL"
    source = "generated" if case.flow == "data_generation" else case.source
    return Result(case.id, status, detail, time.monotonic() - started, keys, source)


def compare_hash_keys(results: list[Result]) -> list[Result]:
    """One result per source: every passed ingestion case got the same keys, and
    every data generation the same rows."""
    found = []
    for source in (*SOURCES, "generated"):
        passed = [
            r
            for r in results
            if r.source == source and r.status == "PASS" and r.hash_keys
        ]
        if len(passed) < 2:
            continue
        reference = passed[0]
        different = [r.case for r in passed[1:] if r.hash_keys != reference.hash_keys]
        found.append(
            Result(
                f"hash_keys_{source}",
                "FAIL" if different else "PASS",
                f"differ from {reference.case}: {', '.join(different)}"
                if different
                else f"same rows in {len(passed)} cases",
            )
        )
    return found


def latest_summary(settings: Settings) -> Path | None:
    runs = sorted((settings.e2e / "runs").glob("*/summary.json"))
    return runs[-1] if runs else None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the testing guide's flows on each combination (see the module docstring)."
    )
    parser.add_argument(
        "--config", default="~/.debussy-e2e.toml", help="the settings file"
    )
    parser.add_argument(
        "--only",
        help="axis=value[+value],... (axes: " + ", ".join(AXES) + "); "
        "a source filter selects ingestion cases only",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="list the selected cases and why any is skipped",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="write the logs with the commands, run nothing",
    )
    parser.add_argument(
        "--rerun-failed",
        action="store_true",
        help="the cases that failed in the latest run",
    )
    parser.add_argument(
        "--setup-airflow",
        action="store_true",
        help="prepare <home>/airflow for the Airflow cases (the guide's section 4.1)",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="a case skipped for any reason but a source or warehouse left out "
        "of the settings file fails the run (for CI)",
    )
    parser.add_argument(
        "--keep",
        action="store_true",
        help="keep the e2e source, storage and DuckDB files",
    )
    args = parser.parse_args(argv)

    settings = Settings.load(Path(os.path.expanduser(args.config)))
    cases = select(all_cases(), parse_filter(args.only))
    if args.rerun_failed:
        summary = latest_summary(settings)
        if summary is None:
            raise SystemExit("No earlier run to rerun")
        failed = {
            r["case"] for r in json.loads(summary.read_text()) if r["status"] == "FAIL"
        }
        cases = select([c for c in all_cases() if c.id in failed], {})
    if args.list:
        for case in cases:
            reason = skip_reason(case, settings)
            print(f"{case.id:55} {'skip: ' + reason if reason else 'ready'}")
        return 0

    folder = settings.e2e / "runs" / datetime.now().strftime("%Y%m%d-%H%M%S")
    folder.mkdir(parents=True, exist_ok=True)
    if args.setup_airflow:
        with open(folder / "setup-airflow.log", "w") as log:
            setup_airflow(settings, log, args.dry_run)
    runnable = [c for c in cases if skip_reason(c, settings) is None]
    with open(folder / "prepare.log", "w") as log:
        prepare(runnable, settings, log, args.dry_run, args.keep)
    results: dict[str, Result] = {}
    for case in cases:
        if sys.stdout.isatty():
            print(f"{case.id:55} ...", end="\r", flush=True)
        result = run_case(case, settings, folder, args.dry_run, results)
        results[case.id] = result
        if not_configured(result):
            if sys.stdout.isatty():
                print(" " * 60, end="\r")
            continue
        print(f"{case.id:55} {result.status:4} {result.seconds:6.0f}s  {result.detail}")
    extra = compare_hash_keys(list(results.values()))
    for result in extra:
        print(f"{result.case:55} {result.status:4}         {result.detail}")
    everything = [*results.values(), *extra]
    (folder / "summary.json").write_text(
        json.dumps([asdict(r) for r in everything], indent=2)
    )
    counts = {
        s: sum(r.status == s for r in everything)
        for s in ("PASS", "FAIL", "SKIP", "DRY")
    }
    hidden = [r for r in everything if not_configured(r)]
    if hidden:
        names = sorted({r.detail.split()[1] for r in hidden})
        print(
            f"{len(hidden)} cases not configured ({', '.join(names)}): --list shows them"
        )
    print(
        ", ".join(f"{n} {s.lower()}" for s, n in counts.items() if n),
        f"- logs in {folder}",
    )
    blocked = [r for r in everything if r.status == "SKIP" and not not_configured(r)]
    if counts["FAIL"] or (args.strict and blocked):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
