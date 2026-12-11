<div align="center">

<img src="docs/images/debussy_logo.png" alt="Debussy logo" width="180" />

# Debussy

**Compose data pipelines like music — low-code, self-service, production-ready.**

[![PyPI version](https://img.shields.io/pypi/v/debussy?style=flat-square&logo=pypi&logoColor=white)](https://pypi.org/project/debussy/)
[![PyPI downloads](https://img.shields.io/pypi/dm/debussy?style=flat-square&logo=pypi&logoColor=white)](https://pypi.org/project/debussy/#files)
[![Python](https://img.shields.io/pypi/pyversions/debussy?style=flat-square&logo=python&logoColor=white)](https://pypi.org/project/debussy/)
[![Apache Airflow](https://img.shields.io/badge/Airflow-3.4%2B-017CEE?style=flat-square)](https://airflow.apache.org/)
[![CI](https://img.shields.io/github/actions/workflow/status/debussy-labs/debussy/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/debussy-labs/debussy/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/actions/workflow/status/debussy-labs/debussy/release.yml?style=flat-square&label=Release)](https://github.com/debussy-labs/debussy/actions/workflows/release.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue?style=flat-square)](LICENSE)
[![Issues](https://img.shields.io/github/issues/debussy-labs/debussy?style=flat-square)](https://github.com/debussy-labs/debussy/issues)
[![Stars](https://img.shields.io/github/stars/debussy-labs/debussy?style=flat-square)](https://github.com/debussy-labs/debussy/stargazers)
[![Forks](https://img.shields.io/github/forks/debussy-labs/debussy?style=flat-square)](https://github.com/debussy-labs/debussy/network)
[![Discord](https://img.shields.io/badge/Discord-Join%20us-5865F2?style=flat-square&logo=discord&logoColor=white)](https://discord.gg/FpNX79pY)

</div>

<div align="center">

[Description](#description) · [Key Features](#key-features) · [Key Benefits](#key-benefits) · [Quick Start](#quick-start) · [Integrations](#integrations) · [Full Documentation](#full-documentation) · [Communication](#communication) · [Contributions](#contributions) · [Security](#security) · [Changelog](#changelog) · [License](#license)

</div>

---

## Description

[Debussy](https://github.com/debussy-labs/debussy/wiki) is a free, open-source, opinionated data architecture and engineering framework. It helps data analysts and engineers build better data platforms through first-class, low-code, self-service pipelines.

In data engineering, teams keep reinventing the wheel. Software engineering practices such as [DRY](https://en.wikipedia.org/wiki/Don%27t_repeat_yourself), [KISS](https://en.wikipedia.org/wiki/KISS_principle) and [YAGNI](https://en.wikipedia.org/wiki/You_aren%27t_gonna_need_it) are still rarely adopted, even though orchestration tools (e.g. [Apache Airflow](https://airflow.apache.org/), [Prefect](https://www.prefect.io/), [Dagster](https://dagster.io/)) and distributed processing engines (e.g. [Apache Spark](https://spark.apache.org/), [Apache Beam](https://beam.apache.org/)) abound. Each new pipeline still tends to become a lengthy development project — like building a web application without a framework such as [Django](https://www.djangoproject.com/) or [Flask](https://palletsprojects.com/p/flask/).

Worse, these tools share core concepts but use very different syntaxes and features, which makes migrations daunting. Adopting them also does not automatically produce sound data architecture (data modeling, lifecycle management, and so on). Most companies solve this with in-house frameworks, missing the opportunity for collaboration and wider adoption of data architecture and software engineering best practices.

That is why we built Debussy: a code generation engine for orchestration tools, currently supporting Airflow, with more orchestrators on the roadmap. Its musical semantic model decouples pipeline logic from the orchestrator and enables a low-code approach. Debussy also ships pipeline templates for ingestion, transformation and reverse ETL, with those best practices built in.

### The semantic model in one minute

Debussy borrows its vocabulary from music so that pipeline structure is easy to reason about:

| Concept | Musical metaphor | What it means in Debussy |
| --- | --- | --- |
| **Composition** | A complete piece | A pipeline configuration: DAG parameters plus the movements to play. It builds one or more DAGs. |
| **Movement** | A self-contained section of a piece | One extraction or transformation unit (for example, one source table), rendered as a task group. |
| **Phrase** | A melodic line within a movement | A sequence of related steps, chained in execution order. |
| **Motif** | A short, recurring musical idea | The smallest reusable building block, such as a BigQuery load or a dbt run. It describes its tasks as named actions with plain params, without knowing which orchestrator runs them. |

The same pipeline runs on Airflow or locally. Each orchestrator turns the motifs' named actions into its own tasks:

```mermaid
flowchart LR
    config["Pipeline config<br/>YAML or Python"] --> core["<b>Debussy Core</b><br/>named actions"]
    core --> airflow["<b>orchestrator/airflow</b><br/>provider operators"]
    core --> local["<b>orchestrator/local</b><br/>debussy run"]
    airflow --> task["<b>Engine and provider</b><br/>pandas, Spark, dbt<br/>Google Cloud, no cloud, databases"]
    local --> task
```
airflow --> task["Engine and Provider<br/>pandas, Spark, dbt<br/>Google Cloud, no cloud, databases"]
local --> task

The [architecture section of the wiki](https://github.com/debussy-labs/debussy/wiki#architecture) has the detailed diagram.

## Key Features

- Generate dynamic pipelines from YAML configuration files or directly in Python.
- Describe pipelines with a semantic model that abstracts the orchestrator.
- Integrate first-class data projects such as Airflow, Spark and dbt out of the box.
- Keep the core package independent of Airflow; install only the extras your platform needs.

## Key Benefits

&#10004; Shorter delivery time and lower pipeline development cost, with higher ROI <br />
&#10004; Less pipeline debt through sound software engineering design principles <br />
&#10004; Data architecture best practices built into your platform <br />

## Quick Start

Debussy's core requires Python 3.11+. The Airflow orchestrator requires Apache Airflow 3.4+ (`>=3.4,<4`). Since the Airflow integrations are currently GCP-based, we recommend deploying to [Cloud Composer](https://cloud.google.com/composer).

To get started:

1. [Select or create a Google Cloud Platform project](https://console.cloud.google.com/cloud-resource-manager).
2. [Enable billing for your project](https://cloud.google.com/billing/docs/how-to/modify-project#enable_billing_for_a_project).
3. [Create a Cloud Composer 3 environment](https://cloud.google.com/composer/docs/composer-3/create-environments) running Airflow 3.
4. Install Debussy on your Cloud Composer instance, with the extras your pipelines need (see [Installation](#installation)).
5. Read the [User's Guide](https://github.com/debussy-labs/debussy/wiki/User's-Guide) and the [examples](https://github.com/debussy-labs/debussy/tree/main/examples) to learn how to use it!

### Installation

The base package (`pip install debussy`) contains the orchestrator-neutral core, the local orchestrator and the `debussy` command, pandas, pyarrow and SQLAlchemy. It has no cloud SDK: each cloud is an extra, and so is Airflow:

| Extra | Adds | Use it for |
| --- | --- | --- |
| `airflow` | The Airflow orchestrator (`debussy.orchestrator.airflow`): Apache Airflow 3.4+ and the standard provider | Every pipeline that generates an Airflow DAG |
| `gcp` | The Google Cloud client libraries (BigQuery, Cloud Storage, Dataproc, Secret Manager) | GCP pipelines run locally with `debussy run` |
| `airflow-gcp` | `airflow`, `gcp` and the Airflow Google provider, whose operators the GCP motifs use | GCP pipelines on Airflow |
| `dbt` | `dbt-bigquery` | dbt transformation pipelines |
| `mysql` | `PyMySQL` | MySQL sources ingested with pandas, and reverse ETL to MySQL run locally |
| `airflow-mysql` | `airflow`, `mysql` and the Airflow MySQL provider | Reverse ETL to MySQL on Airflow with the provider's hook (without it, `airflow` and `mysql` are enough: the operator falls back to SQLAlchemy) |
| `postgresql` | `psycopg` | PostgreSQL sources ingested with pandas, and reverse ETL to PostgreSQL run locally |
| `airflow-postgresql` | `airflow`, `postgresql` and the Airflow PostgreSQL provider | Reverse ETL to PostgreSQL on Airflow |
| `mssql` | `pymssql` | SQL Server sources ingested with pandas, and reverse ETL to SQL Server run locally |
| `airflow-mssql` | `airflow`, `mssql` and the Airflow Microsoft SQL Server provider | Reverse ETL to SQL Server on Airflow |
| `actian` | `pyodbc` (also needs the Actian Client's ODBC driver) | Ingres sources (Ingres, Actian X, Vector, Actian Data Platform) ingested with pandas over ODBC |
| `actian-jdbc` | `JPype1` (also needs Java) | The same over JDBC, with nothing else to install |
| `nocloud` | `duckdb` | Running with no cloud: DuckDB as the warehouse |
| `spark` | `pyspark` (also needs Java) | The Spark engine's `local` runner: Spark jobs on this machine, with no cluster |
| `sftp` | `paramiko` | Reverse ETL to SFTP run locally |
| `airflow-aws` | `airflow` and the Airflow Amazon provider | Reverse ETL to S3 on Airflow (with `airflow-gcp`) |
| `airflow-azure` | `airflow` and the Airflow Microsoft Azure provider | Reverse ETL to Azure Blob Storage or Data Lake Storage Gen2 on Airflow (with `airflow-gcp`) |
| `airflow-sftp` | `airflow`, `sftp` and the Airflow SFTP provider | Reverse ETL to SFTP on Airflow (with `airflow-gcp`) |

All pipelines that ship with Debussy run on Airflow today, so a typical installation is `pip install "debussy[airflow-gcp,dbt]"`, plus `airflow-mysql` (or `airflow-postgresql`, `airflow-mssql`) and `airflow-sftp` for the reverse ETL destinations you use.

### Defining pipelines

A pipeline file such as `pipelines/example.yaml` becomes a DAG when it has a top-level `composition_type` key. Here is a real, minimal example from [`examples/data_ingestion/bigquery_ingestion_full/composition.yaml`](examples/data_ingestion/bigquery_ingestion_full/composition.yaml) (the referenced `raw_table_definition` is a separate schema file, next to the YAML: `${DEBUSSY__PIPELINE_FOLDER}` is the folder of the pipeline file itself):

```yaml
composition_type: bigquery_ingestion
name: bigquery_ingestion_full
source:
  type: bigquery
  name: example
pipeline:
  id: bigquery_ingestion_full
  description: BigQuery full ingestion example. Fixing a partition and always overwriting it. Versioning on storage
  schedule: "*/30 * * * *" # At every minute.
  start_date: !!timestamp 2022-01-01 00:00:00
  tags:
    - framework:debussy
    - project:example
    - source:bigquery
    - type:ingestion
    - load:full
    - tier:2
  airflow:
    catchup: false
    default_args:
      owner: debussy
movements:
  - name: sintetico_full
    raw_table_definition: ${DEBUSSY__PIPELINE_FOLDER}/table_def_sintetico_full.yaml
    extraction_query: SELECT 'dado' as data, TIMESTAMP '{{ logical_date }}' as airflow_logical_date
    extract_connection_id: google_cloud_debussy
    data_partitioning:
      gcs_partition_schema: _load_flag=full/_ts_window_start=0001-01-01 00:00:00/_ts_window_end=9999-01-01 00:00:00/_logical_ts=1970-01-01/_ingestion_ts={{ run_start }}
      destination_partition: 1970
```

Every pipeline is a composition of movements, and every pipeline type reads the same top-level keys:

- `name` names the pipeline's tables and paths.
- `pipeline` says how it is scheduled (below).
- `movements` lists its movements; each type has its own movement fields.
- `engine` (the types that have one: `rdbms_ingestion` extracts and the reverse ETL to a database loads with it) is `pandas`, the default, or `spark`, as a name or a mapping with the engine's settings: `engine: {type: spark, runner: local, packages: [...]}` (see [docs/local.md](docs/local.md)).
- `source` (ingestion only) says where the data comes from: `type`, `name` and, for `rdbms_ingestion`, `connection`.

The 1.x keys (`ingestion_parameters`, `transformation_parameters` and `extraction_movements`; `extraction_engine`, `load_engine` and `spark_config`; `source_type`, `source_name` and `source_connection`; a top-level `description`) still work, with a deprecation warning, until 3.0; `debussy migrate` rewrites them.

`pipeline` holds the keys every orchestrator understands: `id`, `description`, `tags`, `schedule`, `timezone`, `start_date`, `end_date`, `max_active_runs`, `retries` and `retry_delay` (seconds). Settings of one orchestrator go under its name, such as `pipeline.airflow` (`catchup`, `default_args` or any other DAG argument). The old `dag_parameters` section (with `dag_id`) still works, with a deprecation warning, until 3.0; `debussy migrate` rewrites it.

Supported values of `composition_type` are `bigquery_ingestion`, `rdbms_ingestion`, `dbt_transformation`, `reverse_etl_warehouse_to_rdbms` and `reverse_etl_warehouse_to_storage`. Other YAML files, such as table schemas, are ignored. Add `os_env_prefix: MY_PIPELINE` if the YAML references `${MY_PIPELINE_WINDOW_START}` and `${MY_PIPELINE_WINDOW_END}` (see [`composition_daily.yaml`](examples/data_ingestion/mysql_sakila_ingestion/composition_daily.yaml)). Relative paths are resolved against Airflow's `dags_folder`.

Add one loader file to the Airflow DAGs folder; it generates one DAG per pipeline. This is the exact [`examples/dags.py`](examples/dags.py) loader:

```python
from debussy.orchestrator.airflow import load_dags

load_dags(
    globals(),
    pipelines_dir="examples",
    environment_file="examples/environment.yaml",
)
```

For your own pipelines, point `pipelines_dir` at your folder (for example, `"pipelines"`) and `environment_file` at your environment file.

The Python API works the same way: build the config objects and pass them to `load_dags(globals(), pipelines=[config])`. Abridged from [`mysql_sakila_ingestion_yamless.py`](examples/data_ingestion/mysql_sakila_ingestion/mysql_sakila_ingestion_yamless.py):

```python
import datetime as dt

from debussy.orchestrator.airflow import load_dags
from debussy.core.config.pipeline import ConfigPipeline
from debussy.core.config.environment import ConfigEnvironment
from debussy.pipeline.data_ingestion.config.movement_parameters import (
    RdbmsDataIngestionMovementParameters,
)
from debussy.pipeline.data_ingestion.config.rdbms import (
    ConfigRdbmsDataIngestion,
)

environment = ConfigEnvironment.load_from_file("examples/environment.yaml")
pipeline = ConfigPipeline(
    id="mysql_sakila_ingestion_yamless",
    description="MySQL ingestion example from the Sakila sample database",
    start_date=dt.datetime(2006, 2, 15),
    schedule="@daily",
    orchestrators={"airflow": {"catchup": True}},
)
composition = ConfigRdbmsDataIngestion(
    name="mysql_sakila_ingestion_yamless",
    pipeline=pipeline,
    environment=environment,
    source={
        "type": "mysql",
        "name": "sakila",
        "connection": f"projects/{environment.project}/secrets/debussy_mysql_dev",
    },
    engine={
        "type": "spark",
        "options": {"machine_type": "n1-standard-2", "num_workers": 0},
    },
    movements=[
        RdbmsDataIngestionMovementParameters(
            name="category",
            extract_connection_id="google_cloud_debussy",
            extraction_query="SELECT category_id, name, last_update FROM sakila.category",
            raw_table_definition={
                "fields": [
                    {"name": "category_id", "data_type": "INT64"},
                    {"name": "name", "data_type": "STRING"},
                    {"name": "last_update", "data_type": "TIMESTAMP"},
                ]
            },
            data_partitioning={
                "gcs_partition_schema": "_load_flag=incr/_logical_ts={{ logical_date }}",
                "destination_partition": "{{ logical_date.strftime('%Y%m%d') }}",
            },
        )
    ],
)

load_dags(globals(), pipelines=[composition])
```

<details>
<summary>Migrating from debussy_concert 1.x</summary>

The package is now `debussy` and Airflow is no longer a mandatory dependency. Run `debussy migrate <dags folder>` to see what changes, then again with `--write` to apply it: it adds `composition_type` (and `os_env_prefix`) to each composition YAML, renames `dag_parameters` to `pipeline`, groups the source and engine keys into `source` and `engine`, renames the movements key to `movements`, renames the Airflow 2 template names, converts the environment file, and replaces the `airflow_easy_setup` files with one `load_dags` file. It lists what is left by hand, such as custom code that imports `debussy_concert`. The `debussy_airflow` package is no longer needed. Airflow 2 users should stay on `debussy_concert<2`.

</details>

### Environment

Each deployment has one environment file that says where the data lives, so pipelines never hard-code bucket or dataset names. Debussy is opinionated about the layers: it follows the **TRACER** model, four inbound layers (Transient, Raw, Clean, Enhanced) and one outbound layer (Reverse ETL).

```yaml
providers:
  main: {type: gcp, connection_id: google_cloud_debussy, project: my-project, region: us-central1}
warehouse: {type: bigquery, provider: main}   # or duckdb
layers:
  transient:   {landing_bucket: gs://my-bucket/landing}
  raw:         {raw_vault_bucket: gs://my-bucket/raw_vault, raw_dataset: debussy_raw}
  clean:       {trusted_dataset: debussy_trusted}
  enhanced:    {refined_dataset: debussy_refined}
  reverse_etl: {reverse_etl_dataset: debussy_reverse_etl, temp_dataset: debussy_temp, reverse_etl_bucket: gs://my-bucket/reverse_etl}
```

`debussy init` writes this file for you, asking for each value with a default, and `debussy env check` / `debussy env create` check the buckets and datasets it names and create the missing ones after asking. Pipelines read the values as `${DEBUSSY__<KEY>}` (`${DEBUSSY__PROJECT}`, `${DEBUSSY__RAW_VAULT_BUCKET}`...), so the examples run on your project with no other change.

Ingestion keeps the full history in the raw vault and loads the raw tables; the clean and enhanced layers are built on top; reverse ETL goes from a query to files delivered to other systems. [Environment and data layers](https://github.com/debussy-labs/debussy/wiki/Environment-and-data-layers) in the wiki describes every key, the Spark engine settings and a local example.

## Project structure

Debussy keeps three things apart: the orchestrator that schedules and runs the tasks, the engine that processes the data inside a task, and the provider where the data and the credentials are. A pipeline is written once against the semantic model and runs with any combination the installed extras support.

```
debussy/
├── cli/            # the debussy command: init, env, validate, plan and run
├── core/           # semantic model, contracts (tasks, actions, tables, workflow),
│                   # config; no orchestrator, engine or cloud code
├── engine/         # processing inside a task (pandas, spark)
├── orchestrator/   # airflow (DAGs) and local (in-process runs)
├── pipeline/       # the shipped pipelines: data_ingestion, data_transformation, reverse_etl
└── provider/       # where the data and credentials are: cloud/ (gcp, aws, azure, nocloud),
                    # platform/ (actian), transfer/ (sftp), and the neutral routing/ and connections/
```

The [Architecture section of the wiki](https://github.com/debussy-labs/debussy/wiki#architecture) has the detailed tree and where to add a pipeline, an action, a cloud, an engine or a warehouse.

### Running pipelines without Airflow

The `debussy` command validates, plans and runs a pipeline in-process. GCP pipelines need the `gcp` extra, which has the Google Cloud client libraries:

```bash
debussy validate pipelines/sales.yaml
debussy plan pipelines/sales.yaml
debussy run pipelines/sales.yaml --logical-date 2026-11-26
```

With the `nocloud` extra alone, a pipeline can also run with no cloud at all: `--local` keeps everything under `.debussy/local` (storage, a DuckDB warehouse, run summaries), or `--storage-root DIR` reads and writes each bucket URI, `<scheme>://<bucket>/<path>`, as `DIR/<bucket>/<path>`, and `--warehouse FILE` (or `warehouse: duckdb` in the environment YAML) runs the warehouse actions, tables, loads, queries and extracts, on a DuckDB file. [`examples/data_ingestion/sqlite_sakila_ingestion`](examples/data_ingestion/sqlite_sakila_ingestion) ingests a SQLite database this way, and CI runs it on every change. The [local runs guide](docs/local.md) covers the options, partial reprocessing, credentials and what runs only on Airflow.

## Integrations

Debussy works with the tools and systems you already use with your data. Badges below are standardized [shields.io](https://shields.io/) badges, replacing heavyweight external logo images:

| Category | Integration | Notes |
| --- | --- | --- |
| Orchestration | ![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-supported-017CEE?style=flat-square) | An open-source orchestration engine ([airflow.apache.org](https://airflow.apache.org/)) |
| Processing & Transformation | ![Spark](https://img.shields.io/badge/Spark-supported-E25F12?style=flat-square) | Open-source distributed processing engine, used for ingestion pipelines ([spark.apache.org](https://spark.apache.org/)) |
| Processing & Transformation | ![dbt](https://img.shields.io/badge/dbt-supported-FF694A?style=flat-square) | Open-source transformation tool, used for transformation pipelines |
| Storage & Data Warehouse | ![Google Cloud Storage](https://img.shields.io/badge/Google%20Cloud%20Storage-supported-4285F4?style=flat-square) | Cloud blob storage, supported as a data source or destination |
| Storage & Data Warehouse | ![BigQuery](https://img.shields.io/badge/BigQuery-supported-4285F4?style=flat-square) | Serverless, massive-scale SQL analytics platform; the default warehouse |
| Storage & Data Warehouse | ![AWS S3](https://img.shields.io/badge/AWS%20S3-supported-232F3E?style=flat-square) | Cloud blob storage, supported as a data source or destination |
| Relational Databases | ![MySQL](https://img.shields.io/badge/MySQL-supported-00758F?style=flat-square) | Leading open-source database, supported as a data source or destination |
| Relational Databases | ![PostgreSQL](https://img.shields.io/badge/PostgreSQL-supported-336791?style=flat-square) | Leading open-source database, supported as a data source or destination |
| Relational Databases | ![Other SQL RDBMS](https://img.shields.io/badge/Other%20SQL%20RDBMS-JDBC-6C7680?style=flat-square) | Most RDBMS are supported as data sources via JDBC drivers through Spark |

## Full Documentation

See the [Wiki](https://github.com/debussy-labs/debussy/wiki) for full documentation, examples, operational details and more.

## Communication

- [GitHub Issues](https://github.com/debussy-labs/debussy/issues)
- [Discord Server](https://discord.gg/FpNX79pY) ([community guidelines](docs/discord_guidelines.md))

## Contributions

We welcome all community contributions!

To keep the community open and welcoming, Debussy adheres to a [code of conduct](CODE_OF_CONDUCT.md) adapted from the Contributor Covenant.

Please read the [contributing guidelines](CONTRIBUTING.md) before opening an issue or a pull request. They cover issue reporting and pull requests, and point to the wiki's [Contributing Guide](https://github.com/debussy-labs/debussy/wiki/Contributing-Guide) for the development setup and coding standards.

## Security

Please report vulnerabilities privately, not in public issues: see the [security policy](SECURITY.md), which also explains how Debussy handles credentials (no secrets in pipeline or environment files, temporary connections on Airflow, short-lived credential files for Spark jobs) and what that asks of you.

## Changelog

Release notes are maintained in [`CHANGELOG.md`](CHANGELOG.md), in the [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) format. Upgrading from 1.x? Start with its **Breaking changes** section and the [migration guide](docs/migration.md).

- **2.0.0 (unreleased):** package renamed from `debussy_concert` to `debussy` (import `debussy`, environment variable prefix `DEBUSSY__`), Python 3.11+ and Airflow 3.4+, Airflow code moved to `debussy.orchestrator.airflow`, and Airflow/Google Cloud/dbt/MySQL/SFTP dependencies split into extras. `airflow_easy_setup` and per-pipeline setup files are replaced by `load_dags`.
- **1.2.0:** packaging fixes, `airflow_easy_setup` and Dataproc Serverless support.
- **1.1.0:** Dataproc Serverless support and a BigQuery load-with-schema fix.
- **1.0.0:** improved folder structure and dependencies.
- **0.1.0:** first release.

## License

Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License at [LICENSE](LICENSE) or at <http://www.apache.org/licenses/LICENSE-2.0>.

Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.
