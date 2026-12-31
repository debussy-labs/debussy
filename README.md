<div align="center">

<img src="https://raw.githubusercontent.com/debussy-labs/debussy/main/docs/images/debussy_logo.png" alt="Debussy logo" width="160" />

# Debussy

**Compose data pipelines like music: low-code, portable, production-ready.**

An open-source framework to build data pipelines (ingestion, transformation, reverse ETL)<br/>
from YAML or Python, and run them on the orchestrator, engine and cloud of your choice.

| | |
| --- | --- |
| Package | [![PyPI](https://img.shields.io/pypi/v/debussy?style=flat-square&logo=pypi&logoColor=white)](https://pypi.org/project/debussy/) [![Python](https://img.shields.io/pypi/pyversions/debussy?style=flat-square&logo=python&logoColor=white)](https://pypi.org/project/debussy/) [![Airflow](https://img.shields.io/badge/Airflow-3.4%2B-017CEE?style=flat-square&logo=apacheairflow&logoColor=white)](https://airflow.apache.org/) [![Downloads](https://img.shields.io/pypi/dm/debussy?style=flat-square&logo=pypi&logoColor=white)](https://pypi.org/project/debussy/#files) [![License](https://img.shields.io/badge/license-Apache--2.0-blue?style=flat-square)](https://github.com/debussy-labs/debussy/blob/main/LICENSE) |
| Build | [![CI](https://img.shields.io/github/actions/workflow/status/debussy-labs/debussy/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/debussy-labs/debussy/actions/workflows/ci.yml) [![Coverage](https://img.shields.io/codecov/c/github/debussy-labs/debussy/main?style=flat-square&label=Coverage)](https://app.codecov.io/gh/debussy-labs/debussy) [![Dependency audit](https://img.shields.io/github/actions/workflow/status/debussy-labs/debussy/audit.yml?branch=main&style=flat-square&label=Audit)](https://github.com/debussy-labs/debussy/actions/workflows/audit.yml) [![Release](https://img.shields.io/github/actions/workflow/status/debussy-labs/debussy/release.yml?style=flat-square&label=Release)](https://github.com/debussy-labs/debussy/actions/workflows/release.yml) |
| Code | [![uv](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/uv/main/assets/badge/v0.json&style=flat-square)](https://github.com/astral-sh/uv) [![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json&style=flat-square)](https://github.com/astral-sh/ruff) [![ty](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ty/main/assets/badge/v0.json&style=flat-square)](https://github.com/astral-sh/ty) [![pre-commit](https://img.shields.io/badge/pre--commit-enabled-brightgreen?style=flat-square&logo=pre-commit&logoColor=white)](https://github.com/debussy-labs/debussy/blob/main/.pre-commit-config.yaml) |
| Community | [![Discord](https://img.shields.io/badge/Discord-Join%20us-5865F2?style=flat-square&logo=discord&logoColor=white)](https://discord.gg/etUmCjHMSt) [![Stars](https://img.shields.io/github/stars/debussy-labs/debussy?style=flat-square)](https://github.com/debussy-labs/debussy/stargazers) [![Issues](https://img.shields.io/github/issues/debussy-labs/debussy?style=flat-square)](https://github.com/debussy-labs/debussy/issues) [![Contributor Covenant](https://img.shields.io/badge/Contributor%20Covenant-2.1-4baaaa?style=flat-square)](https://github.com/debussy-labs/debussy/blob/main/CODE_OF_CONDUCT.md) |

[Quickstart](#quickstart) · [Documentation](https://github.com/debussy-labs/debussy/wiki) · [Examples](https://github.com/debussy-labs/debussy/tree/main/examples) · [Contributing](https://github.com/debussy-labs/debussy/blob/main/CONTRIBUTING.md) · [Discord](https://discord.gg/etUmCjHMSt)

</div>

---

## Why Debussy?

Data teams rebuild the same plumbing for every pipeline, and tie it to one orchestrator, one engine and one cloud. Debussy turns short pipeline definitions into runnable workflows, with data architecture and software engineering best practices built in.

- **Write once, run anywhere.** Ready-to-use templates for ingestion, transformation and reverse ETL: a new table is a few lines of YAML. The same pipeline runs on any supported orchestrator, engine and provider (cloud, warehouse, database).
- **Data architecture built in.** The TRACER layers give every table a known origin and quality level. The raw vault keeps every load, so any table can be rebuilt, and reruns never duplicate data.
- **Engineering built in.** Pipelines are validated before they run, on shared, tested code. Secrets stay out of your pipeline files, and you install only the extras you use.

### Why not just...?

- **...an orchestrator (Airflow, Prefect, Dagster)?** They schedule and run your code, but every pipeline is still yours to write, test and keep consistent. Debussy writes the pipelines and hands them to the orchestrator; it does not replace it.
- **...an ELT tool or service?** Connectors move data, but the architecture around it (history, partitions, layers, the way back out) is left to you, and a hosted service sees your data and bills by volume. Debussy is open source, runs in your own cloud, and covers ingestion, transformation and reverse ETL with one model.
- **...CDC?** Change data capture streams every change in near real time, with log access and streaming infrastructure to run. Most analytics needs batches from minutes to a day: Debussy does those with a query and a window, nothing more to operate.
- **...an LLM writing the pipelines?** It writes code fast, but each pipeline becomes another codebase to review and maintain, with its own conventions. With Debussy an LLM (or a person) writes 30 lines of YAML that `debussy validate` checks, and the plumbing is tested code shared by every pipeline.

[Why Debussy](https://github.com/debussy-labs/debussy/wiki/Why-Debussy) has the long answers, and when another tool is the better choice.

## How it works

```mermaid
flowchart LR
    pipeline["Pipeline<br/>(YAML or Python)"] --> core["Debussy Core"]
    env["Environment (YAML)<br/>Cloud, Warehouse, Layers"] --> core
    core --> orchestrators["Orchestrators<br/>Local, Airflow"]
    orchestrators --> work["Engines: pandas, Spark, dbt<br/>Warehouses: BigQuery, Actian, DuckDB<br/>Storage: GCS, S3, ADLS, local"]
```

You describe **what** a pipeline does, in YAML or Python, and the environment file says **where**: the cloud, the warehouse and the data layers. Debussy builds the pipeline's tasks and hands them to an orchestrator:

- **Airflow** gets a DAG, scheduled and monitored as any other.
- **Local** runs the same tasks, in order, in your terminal with `debussy run`. It has no scheduler of its own: run it by hand, in CI, or on a schedule from cron, a Kubernetes CronJob or Cloud Scheduler.

A pipeline is a **composition** of **movements** (one per table), each made of **phrases** and **motifs**, the reusable steps. [Concepts](https://github.com/debussy-labs/debussy/wiki#how-does-debussy-work) explains the model.

## Quickstart

Run a real pipeline on your machine in a few minutes, with no cloud: SQLite in, Parquet files in a local raw vault, DuckDB as the warehouse. You need Python 3.11.5+.

```bash
git clone https://github.com/debussy-labs/debussy.git && cd debussy
pip install -e ".[nocloud]"
debussy init --set platform=none --no-input        # writes environment.yaml: local folders + DuckDB

# a sample source database
mkdir -p .debussy/local/data/sources
python -c "import sqlite3, sys; sqlite3.connect(sys.argv[1]).executescript(open(sys.argv[2]).read())" \
  .debussy/local/data/sources/sakila.db examples/data_ingestion/sqlite_sakila_ingestion/sakila.sql
export SQLITE_SAKILA_CONNECTION='{"path": ".debussy/local/data/sources/sakila.db"}'

PIPELINE=examples/data_ingestion/sqlite_sakila_ingestion/composition.yaml
debussy plan $PIPELINE --env environment.yaml --format tree   # or text, mermaid, dot, sql, json
debussy run  $PIPELINE --env environment.yaml --local \
  --logical-date 2006-02-15 --data-interval-end 2006-02-16
```

```text
sqlite_sakila_ingestion: success (8 success). Summary: .debussy/local/runs/sqlite_sakila_ingestion/<run id>.json
```

The rows are now in DuckDB, in `debussy_raw.sqlite_sakila_film_actor`. The [quickstart guide](https://github.com/debussy-labs/debussy/blob/main/docs/quickstart.md) explains each step and what to try next.

Or let an AI coding assistant do it with you: [the agent skill](https://github.com/debussy-labs/debussy/blob/main/docs/agent-skill.md) takes it from your source database to a pipeline that runs. In Claude Code:

```
/plugin marketplace add debussy-labs/debussy
/plugin install debussy@debussy-labs
```

## A pipeline

This is the pipeline you just ran ([`composition.yaml`](https://github.com/debussy-labs/debussy/blob/main/examples/data_ingestion/sqlite_sakila_ingestion/composition.yaml), trimmed to its essentials):

```yaml
composition_type: rdbms_ingestion          # a ready-to-use template: database to raw vault to warehouse
name: sqlite_sakila_ingestion
os_env_prefix: SQLITE_SAKILA               # gives ${SQLITE_SAKILA_WINDOW_START} and _END
source:
  type: sqlite
  name: sakila
  connection: env:SQLITE_SAKILA_CONNECTION # credentials stay out of the file
pipeline:
  id: sqlite_sakila_ingestion
  schedule: "@daily"
  start_date: {year: 2006, month: 2, day: 15}
movements:                                 # one movement per table
  - name: film_actor
    extraction_query: >
      SELECT actor_id, film_id, last_update FROM film_actor
      WHERE last_update >= '{{ ${SQLITE_SAKILA_WINDOW_START} }}'
        AND last_update <  '{{ ${SQLITE_SAKILA_WINDOW_END} }}'
    extract_connection_id: google_cloud_debussy
    raw_table_definition: ${DEBUSSY__PIPELINE_FOLDER}/table_schemas/sqlite_sakila_film_actor.yaml
    data_partitioning:
      storage_partition_schema: >-
        _load_flag=incr/_ts_window_start={{ ${SQLITE_SAKILA_WINDOW_START}
        }}/_ts_window_end={{ ${SQLITE_SAKILA_WINDOW_END}
        }}/_ts_logical={{ logical_date.strftime('%Y-%m-%d %H:%M:%S%z')
        }}/_ts_ingestion={{ run_start.strftime('%Y-%m-%d %H:%M:%S%z') }}
      destination_partition: "{{ data_interval_start.strftime('%Y%m%d') }}"
```

A [table definition](docs/local.md#table-and-column-descriptions) can describe the table and its columns. The warehouse keeps those descriptions for people and tools that query its catalog.

To run it on Airflow, add one file to the DAGs folder; it builds a DAG for every pipeline YAML it finds:

```python
from debussy.orchestrator.airflow import load_dags

load_dags(
    globals(), pipelines_dir="pipelines", environment_file="pipelines/environment.yaml"
)
```

The [User's Guide](https://github.com/debussy-labs/debussy/wiki/User's-Guide) covers every pipeline type, its keys and pipelines written in Python.

## What's supported

| | Supported | Planned |
| --- | --- | --- |
| **Orchestrators** | Apache Airflow 3.4+, local (`debussy run`) | Prefect, Dagster, Kestra |
| **Engines** | pandas, Spark (local, Dataproc, Dataproc Serverless), dbt 1.x (BigQuery, DuckDB; on Airflow and with `debussy run`) | EMR, polars |
| **Platforms** | Google Cloud, AWS, Azure, no cloud | |
| **File formats** | Parquet (raw vault), CSV, JSON | Iceberg, Delta Lake, Avro |
| **Warehouses** | BigQuery, Actian Data Platform, DuckDB | Snowflake, Databricks |
| **Sources** | MySQL, PostgreSQL, SQL Server, SQLite, Ingres / Actian, BigQuery | Oracle, Db2, Informix and more |
| **Reverse ETL to** | MySQL, PostgreSQL, SQL Server, SQLite, Cloud Storage, S3, ADLS, Azure Blob Storage (Airflow), SFTP, a local path | |
| **Transformations** | SQL on every warehouse (`sql_transformation`), data vaults and star schemas declared in YAML (`data_vault`, `dimensional_model`, provisional), dbt 1.x on BigQuery and DuckDB | |
| **Synthetic data in** | SQLite, MySQL, PostgreSQL, SQL Server (provisional) | MongoDB |

The [roadmap](https://github.com/orgs/debussy-labs/projects/1) and the [integrations page](https://github.com/debussy-labs/debussy/wiki/Integrations) have the details.

**Tested against real services:** BigQuery and Cloud Storage, the Actian warehouse, and MySQL, PostgreSQL and SQL Server as sources and as reverse ETL destinations. CI runs SQLite, DuckDB and local Spark end to end, locally and on Airflow, on every pull request. S3 and ADLS have run only against fake clients in CI, and Ingres not yet against a real instance ([#124](https://github.com/debussy-labs/debussy/issues/124)).

**Not there yet:**

- dbt on Actian is not supported: there is no dbt adapter for Actian. A `sql_transformation` pipeline runs there.
- Reverse ETL into a table without a primary key appends: rerunning a date inserts its rows again. Give the destination table a primary key.
- The DuckDB warehouse reads only local paths, so it suits runs with no cloud.
- Linux and macOS only; on Windows, use WSL 2.

## Installation

```bash
pip install debussy                      # the core and the debussy command
pip install "debussy[nocloud]"           # run with no cloud: DuckDB and local folders
pip install "debussy[airflow-gcp,dbt]"   # Airflow on Google Cloud, with dbt
pip install "debussy[airflow-aws,actian]"  # Airflow on AWS, with the Actian warehouse
```

Debussy needs Python 3.11.5+; the Airflow extras need Airflow 3.4+ (Python 3.14 or earlier). [Every extra](https://github.com/debussy-labs/debussy/wiki/User's-Guide#installation) is listed in the User's Guide.

## Documentation

| | |
| --- | --- |
| [Quickstart](https://github.com/debussy-labs/debussy/blob/main/docs/quickstart.md) | Your first pipeline, locally |
| [User's Guide](https://github.com/debussy-labs/debussy/wiki/User's-Guide) | Install, define an environment and a pipeline, deploy to Airflow, the `debussy` command |
| [Environment and data layers](https://github.com/debussy-labs/debussy/wiki/Environment-and-data-layers) | The environment file and the TRACER layers |
| [Local runs](https://github.com/debussy-labs/debussy/blob/main/docs/local.md) | `debussy run` in depth: no cloud, Spark, credentials, partial reprocessing |
| [Agent skill](https://github.com/debussy-labs/debussy/blob/main/docs/agent-skill.md) | A Claude Code plugin that creates, checks and runs pipelines with you |
| [Examples](https://github.com/debussy-labs/debussy/tree/main/examples) | Every pipeline type, ready to adapt |
| [Architecture and decisions](https://github.com/debussy-labs/debussy/blob/main/docs/architecture.md) | How Debussy is built, in diagrams, and the [decision records](https://github.com/debussy-labs/debussy/tree/main/docs/adr) that explain why |
| [Upgrading from 1.x](https://github.com/debussy-labs/debussy/blob/main/docs/migration.md) | `debussy migrate` and the breaking changes |
| [What you can rely on](https://github.com/debussy-labs/debussy/blob/main/docs/contract.md) | The public keys, commands, exit codes and names, versioning and deprecations |
| [Glossary](https://github.com/debussy-labs/debussy/blob/main/GLOSSARY.md) | The words Debussy uses |
| [Changelog](https://github.com/debussy-labs/debussy/blob/main/CHANGELOG.md) | What changed in each release |

> **Status:** Debussy 2.0 is in release candidates; `pip install debussy` installs the latest one. The 1.x line (`debussy_concert`, Airflow 2) is frozen on the `1.x` branch.

## Community and contributing

Questions and ideas are welcome on [Discord](https://discord.gg/etUmCjHMSt) and in [GitHub issues](https://github.com/debussy-labs/debussy/issues). Contributions of every size help: a bug report, a docs fix, an example, a new database, warehouse or orchestrator.

- Start with [CONTRIBUTING.md](https://github.com/debussy-labs/debussy/blob/main/CONTRIBUTING.md) and the issues labeled [good first issue](https://github.com/debussy-labs/debussy/labels/good%20first%20issue) or [help wanted](https://github.com/debussy-labs/debussy/labels/help%20wanted).
- The [Contributing Guide](https://github.com/debussy-labs/debussy/wiki/Contributing-Guide) has the dev setup, the tests and where each piece of code lives.
- [CODING_STANDARDS.md](https://github.com/debussy-labs/debussy/blob/main/CODING_STANDARDS.md) has the rules reviews check.
- Everyone follows the [code of conduct](https://github.com/debussy-labs/debussy/blob/main/CODE_OF_CONDUCT.md). Report vulnerabilities privately, as the [security policy](https://github.com/debussy-labs/debussy/blob/main/SECURITY.md) says.

If Debussy helps you, a ⭐ helps others find it.

## License

[Apache License 2.0](https://github.com/debussy-labs/debussy/blob/main/LICENSE).
