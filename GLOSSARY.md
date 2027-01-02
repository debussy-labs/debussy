# Glossary

The words Debussy uses, in code, docs, issues and pull requests. When a term here fits, use it; when a new concept needs a name, add it here in the same pull request.

- [The semantic model](#the-semantic-model)
- [Running a pipeline](#running-a-pipeline)
- [The environment](#the-environment)
- [Project words](#project-words)

## The semantic model

Debussy describes every pipeline with four musical terms, from the whole to the smallest part. `debussy.core.model` defines them; [docs/architecture.md](docs/architecture.md#2-semantic-model-and-task-contract) draws them.

### Composition

A whole pipeline: what one pipeline YAML file (or one Python config object) describes. It has a type, such as `rdbms_ingestion` or `reverse_etl_warehouse_to_rdbms` (the `composition_type` key, listed in `COMPOSITION_TYPES` of each pipeline package, and all together in `debussy.pipeline`), and is made of movements. Playing a composition gives one workflow, or one per movement (see [Play](#play)).

_Avoid:_ "DAG" for the composition itself. A DAG is what Airflow builds from it.

### Movement

One unit of data inside a composition, usually one table: the `movements:` list of the YAML. A movement chains its phrases in order.

_Avoid:_ "table" when you mean the movement; a movement may read a query, write a file, or touch several tables.

### Phrase

A step of a movement, such as "export the table to storage" or "load it into the raw layer". A phrase chains its motifs in order.

### Motif

The smallest reusable part: it describes the work of one or a few tasks, as [task specs](#task-spec). A motif with a neutral name (`LoadStorageToTableMotif`, `WarehouseQueryMotif`) emits neutral [actions](#action); a motif named after an engine or a product (`SparkExportRdbmsTableToStorageMotif`) does what its name says.

### Play

The model's public verb ([ADR-0034](docs/adr/0034-play-is-the-models-public-verb-one-workflow-per-movement-on-request.md)). `play` builds a composition as its `pipeline:` section asks: one workflow, or one per movement when `pipeline.split_by_movement` is true. `multi_play` always gives one workflow per movement. `build` and `build_multi_dag` are the hooks a subclass overrides.

### Pipeline type

A family of compositions that Debussy ships: data ingestion, [data transformation](#data-transformation), reverse ETL and [data generation](#data-generation), one package each under `src/debussy/pipeline/`. Each package holds its compositions, configs, movements, phrases and motifs.

### Data transformation

The pipeline type that writes tables from others of the same warehouse: with a dbt project (`dbt_transformation`), or with one `SELECT` per table (`sql_transformation`, [ADR-0047](docs/adr/0047-sql-transformations-run-on-the-warehouse-without-dbt.md)).

### Data generation

The pipeline type that writes synthetic data into a relational database, for an ingestion to read (`synthetic_to_rdbms`, [ADR-0049](docs/adr/0049-synthetic-data-is-numbered-rows-written-to-the-source.md)). Its database is the _target_.

_Avoid:_ "ingestion" for it, and "destination", which is the reverse ETL's word.

### Generator

What gives a column of synthetic data its values: `sequence`, `faker`, `reference`, a Python function... The `generator:` section of a pipeline holds what they share, the seed and the locale.

### Template

What a user sees of a pipeline type: a pipeline that needs only its YAML keys. "Templates, not boilerplate" in the README means the pipeline types.

## Running a pipeline

### Workflow

What an orchestrator runs: a DAG on Airflow, a [plan](#plan) in `debussy run`. A pipeline gives one workflow, or one per movement.

### Orchestrator

What schedules and runs a workflow's tasks: Airflow, or the local orchestrator behind `debussy run` (which has no scheduler). An orchestrator implements `PWorkflowService` (`debussy.core.contracts.workflow`).

_Avoid:_ "engine" for an orchestrator.

### Engine

What processes the data inside a task: pandas in the task's own process, Spark on a [runner](#runner), dbt for transformations, and the synthetic data engine. An engine that runs outside the task has an `engines.<name>` section in the environment.

### Runner

Where an engine that runs outside the task runs: for Spark, `dataproc`, `dataproc_serverless` or `local` (`spark-submit` on this machine). Chosen in `engines.spark.runner` of the environment.

### Task spec

`TaskSpec` (`debussy.core.contracts.tasks`): the orchestrator-neutral description of one task, made by a motif. It runs a Python callable or a named [action](#action). An orchestrator turns each task spec into one of its tasks (an Airflow operator, a step of a local run).

### Action

A named unit of work with plain parameters, such as `warehouse.load`, `storage.to_rdbms` or `spark.submit`. A motif emits it; each orchestrator implements it with what it has: a provider operator on Airflow where one exists, a Python function locally ([ADR-0008](docs/adr/0008-motifs-emit-named-actions-orchestrators-implement-them.md)). Each family of actions has a contract module in `debussy.core.contracts.actions`.

### Plan

What `debussy plan` prints: the tasks of a workflow in the order they run, with their actions and dependencies. The local orchestrator runs a plan.

### Logical date and data interval

The date a run is for, and the window of data it covers (`data_interval_start` to `data_interval_end`), as in Airflow. `debussy run` takes them as `--logical-date`, `--data-interval-start` and `--data-interval-end`. Use the data interval, not the logical date, to name a window's partition.

### Run summary

The JSON file `debussy run` writes for each run (under `.debussy/local/runs/` by default): each task's params, result and error. `--resume` continues a run from it.

### Project

A folder with one environment file and the pipelines that use it, as `debussy new project` creates it. Its root is the folder of the environment file.

### Use case

One thing Debussy does for a user, such as validating or running a pipeline: a function of `debussy.application` that takes values and returns data. An [interface](#interface) calls it ([ADR-0055](docs/adr/0055-interfaces-share-a-layer-of-use-cases.md)).

### Interface

How a user reaches the [use cases](#use-case): the `debussy` command or the [desktop app](docs/gui.md). Each is a package of `debussy.interface`. It turns what the user asked into a call and shows the result. It has no rules of its own, and does not depend on another interface.

### Dialog

What a [use case](#use-case) asks and tells the user while it writes a project or a pipeline (`debussy.application.new.dialog`). Each [interface](#interface) answers it in its own way: the `debussy` command asks on the terminal, or takes the defaults with `--no-input`.

### Local home

The folder `debussy run` keeps its files in: `.debussy/local` in the root of the [project](#project), or the folder `DEBUSSY__LOCAL__HOME` names. It holds the run summaries, downloaded JARs, and, with `--local`, the storage folders and the DuckDB warehouse.

## The environment

### Environment

The YAML file that says where pipelines run: its name (`dev`, `production`), the platform, the warehouse, the [layers](#layer) and the engines ([ADR-0015](docs/adr/0015-the-environment-file-is-the-platform.md)). One environment serves many pipelines, and a pipeline names no cloud or warehouse of its own. `debussy new project` and `debussy init` write one.

_Avoid:_ "config" alone; say "environment" or "pipeline YAML".

### Platform

The cloud the data platform runs on: the top-level `platform:` section, with `type` `gcp`, `aws`, `azure` or `none`. There is one per environment.

### Provider

A package under `src/debussy/provider/` that integrates where data and credentials are, grouped by kind: `cloud/` (GCP, AWS, Azure, `nocloud`), `platform/` (Actian), `database/` (MySQL, PostgreSQL, SQL Server, SQLite) and `transfer/` (SFTP). In the environment, `providers:` lists the other clouds a pipeline reads from or writes to, by a name you choose; never the platform itself.

### Declaration

A module-level constant through which a provider or an engine says what it offers, such as `WAREHOUSES`, `STORAGE_SCHEMES`, `SPARK_RUNNERS` or `SCAFFOLD`. The core, the routers and the orchestrators read declarations, so they name no provider ([ADR-0042](docs/adr/0042-components-depend-in-one-direction-through-a-registry.md)). The docstring of `debussy.provider` lists them.

### Registry

`debussy.registry`: finds the packages of the installation (providers, engines, pipeline types, orchestrators) through their [entry points](#entry-point), and reads their [declarations](#declaration). It imports none of them: each is loaded by name when it is used.

### Entry point

A name and an import path that a distribution lists in its `pyproject.toml`, by group (`debussy.providers`, `debussy.pipelines`...), and that Python keeps in the metadata of what is installed. Debussy finds its own packages, and the ones of other distributions, this way ([ADR-0044](docs/adr/0044-packages-are-found-through-entry-points.md)).

### Integration

What one orchestrator alone has for a provider, such as Airflow's operators, hooks and connections of Google Cloud: a module under `integrations/` in the orchestrator's package (`debussy.orchestrator.airflow.integrations.gcp`).

### Relational database (RDBMS)

A relational database that is a source of the ingestion or a destination of the reverse ETL: MySQL, PostgreSQL, SQL Server, SQLite or Ingres. Its _entry_ is the module, named in its provider's `RDBMS`, with its aliases, drivers, read-only session, upsert and column types ([ADR-0045](docs/adr/0045-each-database-has-one-entry-in-a-registry.md)).

_Avoid:_ "warehouse" for these (Actian is both, and declares each), and "database" alone where a document store could be meant.

### Warehouse

Where the layers' tables live and SQL runs: BigQuery, the Actian warehouse or DuckDB. The `warehouse:` section of the environment. A warehouse implements the five `warehouse.*` actions ([ADR-0012](docs/adr/0012-a-neutral-warehouse-contract.md)).

### Layer

One of the places data goes through, in the TRACER model ([ADR-0014](docs/adr/0014-an-opinionated-layer-model-tracer.md)): **T**ransient, **R**aw, **C**lean, **E**nhanced and **R**everse ETL. Each layer names its bucket and its dataset in the `layers:` section of the environment.

### Data vault

A model of the trusted layer that joins several sources by their business keys and keeps the history of what each one said: hubs have the keys, links how they relate, and satellites the versions of their attributes. A `data_vault` pipeline declares it in YAML, and Debussy writes its SQL ([ADR-0054](docs/adr/0054-models-are-declared-and-debussy-writes-their-sql.md)).

_Avoid:_ "vault" alone where it may be read as the [raw vault](#raw-vault), which is files in a storage.

### Dimensional model

A star schema: facts, such as sales, that point to dimensions, such as customers and products, for reports. A `dimensional_model` pipeline declares it in YAML, over raw tables or over a [data vault](#data-vault), and Debussy writes its SQL.

### Degenerate dimension

A key in a fact with no dimension of its own, such as the number of the order that an item is of. The facts of a [dimensional model](#dimensional-model) over a [data vault](#data-vault) list them in `keys`; over raw tables, it is a column like any other.

### Diagram

The tables of a [data vault](#data-vault), of a [dimensional model](#dimensional-model) or of a source database, with their columns and the lines between their keys (`debussy.application.modeling.diagram`). An [interface](#interface) draws it.

### Draft

The text of a `data_vault` or `dimensional_model` pipeline while an [interface](#interface) changes it (`debussy.application.modeling.draft`). Each change gives another draft, whose model is valid, and the file changes only when one is saved.

### Raw vault

The raw layer's files: every extraction kept as Parquet, partitioned by the run, so the history can be reloaded.

### Dataset

A schema of the warehouse that holds one layer's tables (`raw_dataset`, `trusted_dataset`...). The word comes from BigQuery; on the Actian warehouse a dataset becomes a table name prefix.

### Connection

How a pipeline names credentials without holding them: a connection id (locally `DEBUSSY__CONNECTION__<ID>` or a _saved connection_, on Airflow an Airflow connection), `env:<VARIABLE>`, `file:<path>` or a secret manager reference ([ADR-0016](docs/adr/0016-secrets-never-in-files-credentials-staged-per-run.md)).

_Avoid:_ "secret" for the reference; the secret is what the reference points to.

### Saved connection

A connection that a user keeps on their machine with `debussy connection add` or the desktop app, for every project there: its password is in the vault, and the rest in a file of the user ([ADR-0058](docs/adr/0058-connections-in-the-system-vault.md)).

### Vault

Where the system keeps passwords: Keychain on macOS, Credential Locker on Windows, Secret Service or KWallet on Linux. It is not the raw vault, which has files, nor the data vault, which is a model.

### Extra

An optional part of the package, installed by name (`debussy[airflow-gcp]`, `debussy[nocloud]`). Each orchestrator, engine, cloud and database comes as an extra ([ADR-0013](docs/adr/0013-install-only-what-you-use-extras-per-cloud-and-engine.md)).

## Project words

### Core

`debussy.core`: the semantic model, the contracts and the config. It imports no orchestrator, engine or cloud SDK, and names no provider; tests enforce it.

### Example

A pipeline under `examples/`. Examples are a tested contract: CI builds each one and compares the DAG with a snapshot, and the end-to-end matrix runs them ([ADR-0025](docs/adr/0025-examples-are-a-tested-contract-the-end-to-end-matrix.md)).

### Snapshot

The committed JSON of the DAG an example builds (`tests/characterization`). A change to a generated DAG must change its snapshot on purpose.

### End-to-end matrix

`tests/e2e/matrix.py`: runs the examples across sources, warehouses, engines, orchestrators and flows. Each case is named `e2e_<orchestrator>_<engine>_<flow>_<from>_<to>`.

### ADR

An Architecture Decision Record in `docs/adr/`: one decision, its context and its consequences. [docs/adr/README.md](docs/adr/README.md) explains how they are written and changed.
