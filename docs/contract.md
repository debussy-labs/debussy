# What you can rely on

What a project that uses Debussy may depend on: the files it writes, the commands it runs and the names it imports. Everything not listed here is internal and may change in any release. [CODING_STANDARDS.md](../CODING_STANDARDS.md#public-names-and-deprecation) says how contributors change what is listed.

- [Versions](#versions)
- [Pipeline files](#pipeline-files)
- [Column types](#column-types)
- [The environment file](#the-environment-file)
- [The debussy command](#the-debussy-command)
- [Environment variables](#environment-variables)
- [Python](#python)
- [Extending Debussy](#extending-debussy)
- [Deprecated names](#deprecated-names)

## Versions

Debussy follows [semantic versioning](https://semver.org/) from 2.0.0:

- A **patch** (2.0.1) fixes bugs. It adds and removes nothing listed here.
- A **minor** (2.1.0) adds features: new keys, commands, options, pipeline types, providers. A name it renames keeps working under its old name, with a warning (see [Deprecated names](#deprecated-names)).
- A **major** (3.0.0) may remove deprecated names and change what this page lists. Each removal is in `CHANGELOG.md` under "Breaking changes", with what to do instead, and `debussy migrate` rewrites what it can.

Pre-releases (`2.0.0rc3`, `2.1.0rc1`) may change anything still new in them; the changelog lists every change.

Supported: Python 3.11.5 and later, Airflow 3.4 and later on the Airflow extras, Linux, macOS, and Windows on x64. On Windows, Airflow needs WSL 2. Security fixes go to the latest 2.x release ([SECURITY.md](../SECURITY.md)). The 1.x line (`debussy_concert`) is frozen.

## Pipeline files

A pipeline YAML file is public in full: every key the [User's Guide](https://github.com/debussy-labs/debussy/wiki/User's-Guide) and the [examples](../examples/README.md) show. In particular:

- The shared keys: `composition_type`, `name`, `pipeline` (with `id`, `description`, `tags`, `schedule`, `timezone`, `start_date`, `end_date`, `max_active_runs`, `retries`, `retry_delay`, `split_by_movement`, and `airflow` for Airflow-only settings), `source`, `engine`, `movements` and `os_env_prefix`.
- The composition types: `rdbms_ingestion`, `bigquery_ingestion`, `dbt_transformation`, `sql_transformation`, `reverse_etl_warehouse_to_rdbms`, `reverse_etl_warehouse_to_storage` and, provisional, `synthetic_to_rdbms`, `data_vault` and `dimensional_model`.
- Each pipeline type's movement keys.
- The values a pipeline can use in templates: `logical_date`, `data_interval_start`, `data_interval_end`, `run_start` and `params`; `${<os_env_prefix>_WINDOW_START}` and `${<os_env_prefix>_WINDOW_END}`; `${DEBUSSY__PIPELINE_FOLDER}`, `${DEBUSSY__DAGS_FOLDER}`, and the environment's values as `${DEBUSSY__<KEY>}` (for example `${DEBUSSY__RAW_DATASET}`).
- The id of what a pipeline builds: one workflow named `pipeline.id`, or with `split_by_movement: true` one per movement named `<pipeline id>.<movement name>`. Task ids may change in a minor release when a step is added; the changelog says so.

A YAML file that loads in one 2.x release loads in every later 2.x release, perhaps with a deprecation warning.

One exception is `synthetic_to_rdbms` ([Synthetic data](local.md#synthetic-data)), which is provisional: a minor release may change its keys, and the values that a seed gives. Each change is in the changelog, under "Changed", with what to do. [`docs/schemas/synthetic_to_rdbms.schema.json`](schemas/synthetic_to_rdbms.schema.json) is the JSON Schema of its YAML, for editors and other tools.

`data_vault` ([Data vaults](local.md#data-vaults)) and `dimensional_model` ([Dimensional models](local.md#dimensional-models)) are provisional too: a minor release may change their keys, and the names of the tables and columns that they write, in the same way.

### Table descriptions

An ingestion table definition accepts an optional `description` at the top level and on each field. Both are text. The warehouse actions `warehouse.create_table` and `warehouse.update_table` take the table's `description` separately from the descriptions in `columns`.

When creating an external BigQuery table, `warehouse.create_table` includes the descriptions of explicitly supplied columns in the table schema. With no columns, BigQuery infers the schema from the files.

An `rdbms_ingestion` movement accepts `descriptions: definition` (the default) or `descriptions: source`. The latter adds a task, `copy_source_descriptions`, after the load. It fills omissions from the source catalog on each run. Explicit text in the definition takes precedence. Empty text requests no comment change. See [Table and column descriptions](local.md#table-and-column-descriptions) for limits and privacy considerations.

## Column types

A table definition (the file `raw_table_definition` names, or the mapping written there) declares its type system at the root:

```yaml
type_system: iso
fields:
  - {name: id, data_type: BIGINT, constraint: REQUIRED}
  - {name: price, data_type: "DECIMAL(10, 2)"}
  - {name: created_at, data_type: TIMESTAMP WITH TIME ZONE}
```

`type_system` is `iso` or `bigquery`. Without it, a definition is read as `bigquery`, with a deprecation warning, until 3.0, where the default becomes `iso`. `debussy migrate` rewrites definitions to `iso`.

A misspelled type fails when the file is loaded. A type the warehouse cannot hold fails in `debussy validate` and when Airflow builds the DAG, before any task runs.

### ISO types (`type_system: iso`)

The predefined types of ISO/IEC 9075-2 (SQL:2016 and SQL:2023), case-insensitive:

| Type | Abbreviations |
| --- | --- |
| `CHARACTER(n)`, `CHARACTER VARYING(n)`, `CHARACTER LARGE OBJECT` | `CHAR(n)`, `VARCHAR(n)`, `CLOB` |
| `BINARY(n)`, `BINARY VARYING(n)`, `BINARY LARGE OBJECT` | `VARBINARY(n)`, `BLOB` |
| `SMALLINT`, `INTEGER`, `BIGINT` | `INT` |
| `NUMERIC(p, s)`, `DECIMAL(p, s)` | `DEC(p, s)` |
| `REAL`, `DOUBLE PRECISION`, `FLOAT(p)` | |
| `BOOLEAN` | |
| `DATE`, `TIME(p)`, `TIMESTAMP(p)`, `TIMESTAMP(p) WITH TIME ZONE` | `... WITHOUT TIME ZONE` |
| `INTERVAL <qualifier>`, such as `INTERVAL DAY TO SECOND` | |
| `JSON` | |
| `ROW(name type, ...)` (or `ROW` with `fields`), `<type> ARRAY` (or the constraint `REPEATED`) | |

Debussy's choices where ISO leaves them to the implementation, or has no type:

- `VARCHAR` and `VARBINARY` without a length are unbounded, as in PostgreSQL.
- `NUMERIC` and `DECIMAL` without a precision are `(38, 9)`.
- Fractional seconds have microseconds (`(6)`) by default, and nanoseconds (`(9)`) at most. See [Fractional seconds](#fractional-seconds).
- `INTERVAL` without a qualifier holds every field. BigQuery and DuckDB take it; Actian needs the qualifier.
- `GEOGRAPHY`, which ISO SQL does not have, is accepted as an extension type. It is `GEOGRAPHY` on BigQuery and text (WKT) on DuckDB and Actian, where spatial functions need a conversion first.

`TIME WITH TIME ZONE`, `DECFLOAT`, `MULTISET` and nested arrays are not supported.

In flow style (`{name: price, data_type: "DECIMAL(10, 2)"}`), quote a type that has a comma.

### BigQuery types (`type_system: bigquery`)

The names of Debussy 1.x, with BigQuery's meanings: `STRING`, `BYTES`, `INT64`/`INTEGER`, `FLOAT64`/`FLOAT`, `NUMERIC`, `BIGNUMERIC`, `BOOL`/`BOOLEAN`, `DATE`, `TIME`, `DATETIME`, `TIMESTAMP` (an instant), `INTERVAL`, `JSON`, `GEOGRAPHY` and `RECORD`/`STRUCT`, without parameters.

`TIMESTAMP`, `INTEGER`, `FLOAT` and `NUMERIC` are in both type systems. `TIMESTAMP` differs most: an instant in `bigquery`, a date and time without a zone in `iso`.

### Types in each warehouse

| ISO | BigQuery | DuckDB | Actian | `debussy migrate` rewrites to it from |
| --- | --- | --- | --- | --- |
| `CHAR(n)`, `VARCHAR(n)` | `STRING` (`maxLength`) | `VARCHAR` | `VARCHAR(n)`, n ≤ 32000 | |
| `VARCHAR`, `CLOB` | `STRING` | `VARCHAR` | `VARCHAR(4000)` | `STRING` (to `VARCHAR`) |
| `BINARY(n)`, `VARBINARY[(n)]`, `BLOB` | `BYTES` (`maxLength`) | `BLOB` | `VARBYTE(n)`, 4000 without a length | `BYTES` (to `VARBINARY`) |
| `SMALLINT`, `INTEGER`, `BIGINT` | `INT64` | same | same | `INT64`, `INTEGER` (to `BIGINT`) |
| `DECIMAL(p, s)`, p ≤ 38 | `NUMERIC`, or `BIGNUMERIC` when it does not fit | `DECIMAL(p, s)` | `DECIMAL(p, s)` | `NUMERIC` (to `NUMERIC(38, 9)`) |
| `DECIMAL(p, s)`, p > 38 | `BIGNUMERIC` | fails | fails | `BIGNUMERIC` (to `NUMERIC(76, 38)`) |
| `REAL`, `DOUBLE PRECISION`, `FLOAT(p)` | `FLOAT64` | `DOUBLE` | `FLOAT8` | `FLOAT64`, `FLOAT` (to `DOUBLE PRECISION`) |
| `BOOLEAN` | `BOOL` | `BOOLEAN` | `BOOLEAN` | `BOOL` |
| `DATE` | `DATE` | `DATE` | `ANSIDATE` | |
| `TIME` | `TIME` | `TIME` | `TIME(6)` | |
| `TIMESTAMP` | `DATETIME` | `TIMESTAMP` | `TIMESTAMP` | `DATETIME` |
| `TIMESTAMP WITH TIME ZONE` | `TIMESTAMP` | `TIMESTAMPTZ` | `TIMESTAMP WITH TIME ZONE` | `TIMESTAMP` |
| `INTERVAL` | `INTERVAL` | `INTERVAL` | `INTERVAL` | |
| `JSON` | `JSON` | `JSON` | `VARCHAR(4000)` | |
| `GEOGRAPHY` | `GEOGRAPHY` | `VARCHAR` | `VARCHAR(4000)` | |
| `ROW` | `RECORD` | `STRUCT` | fails | `RECORD`, `STRUCT` (to `ROW`) |
| `ARRAY` | mode `REPEATED` | `<type>[]` | fails | |

Actian reads a `TIME` column of a file as a timestamp, so the raw vault's files for an Actian warehouse hold it as a timestamp of 1970-01-01, and the load converts it back.

BigQuery cannot load a `JSON` column from Parquet with a load job, which is free, so a table with one is loaded by a query, billed for the bytes it reads.

A `BIGNUMERIC` column that must also run on DuckDB or Actian needs a precision of at most 38 digits, for example `DECIMAL(38, 20)`. A table that already exists keeps its columns: Debussy never changes the type of one.

On Airflow, the reverse ETL writes decimals to SQL Server in fixed-point notation. A zero from a `DECIMAL(38, 9)` column reaches the hook as `0.000000000`, so the query can keep all nine decimal places.

### Fractional seconds

| Digits | Databases | Warehouses |
| --- | --- | --- |
| 9 | Ingres | Actian |
| 7 | SQL Server (the default of `datetime2`, `time` and `datetimeoffset`) | |
| 6 | MySQL, PostgreSQL | BigQuery, DuckDB |

To keep the seven digits of a SQL Server `datetime2` on Actian, declare the column as `TIMESTAMP(7)`. The raw vault's files hold a column with more than six digits as text (`2024-01-31 12:00:00.1234567`), because the time types of the engines and of Parquet cannot hold both these digits and dates such as `9999-12-31`, and the load converts it.

A warehouse or a database that holds fewer digits gets the ones it holds, with a warning in the log. DuckDB's `TIMESTAMP_NS` is not used: it ends in the year 2262. To keep every digit on BigQuery or DuckDB, cast the column to text in the extraction query (`CONVERT(VARCHAR(27), created_at, 121)`) and declare it as `VARCHAR(27)`.

With the pandas engine, SQL Server returns these columns as text by itself when every column of the query has a name and SQL Server can describe the query (not one that reads a temporary table); otherwise, and for Ingres, cast the column to text in the query and declare it with its digits. Without that, it has six digits and the task warns. The Spark engine reads them as text from any database.

The reverse ETL reads at most six digits from the warehouse.

### What the ingestion engines write

The pandas and Spark engines cast each column of an RDBMS extraction to its declared type, so the files match the table. A value that does not fit (more decimal places than the scale, too many digits, an integer out of range) fails the task instead of being rounded or lost; only floating-point values are rounded to a decimal's scale, and [fractional seconds](#fractional-seconds) lose the digits the type does not have. Neither engine casts `JSON`, `INTERVAL`, `GEOGRAPHY`, nested columns, arrays or decimals of more than 38 digits, which are written as the driver returns them. Spark has no time of day, so it writes `TIME` as text.

## The environment file

The required `name`, the sections `platform`, `providers`, `warehouse`, `layers` and `engines`, and the keys the [Environment and data layers](https://github.com/debussy-labs/debussy/wiki/Environment-and-data-layers#every-key) page lists. `DEBUSSY_ENVIRONMENT_FILE` names the file; otherwise Debussy uses the nearest `environment.yaml`. The flat layout of 1.x and of the first 2.0 pre-releases is not read: `debussy migrate` converts it.

## The debussy command

The commands `init`, `env check`, `env create`, `new project`, `new pipeline`, `schema generate`, `schema check`, `plan`, `validate`, `run` and `migrate`, their options as `debussy <command> --help` shows them, and these outputs:

- `debussy plan --format json`, the [JSON output](#json-output) of the checks, and the JSON run summary that `debussy run` writes: a minor release may add fields, but does not remove or rename one.
- `debussy plan` in the `text`, `tree`, `mermaid` and `dot` formats is for people: its layout may change.
- The files that `debussy new` and `debussy schema generate` write are valid in the release that writes them. Their text may change in any release.
- Messages and logs are for people too: do not parse them.

### JSON output

`debussy validate`, `debussy schema check` and `debussy env check` take `--json`, and print one object on the standard output. Its `ok` says what the exit code says: `true` with 0, `false` with 1. With 2 there is no JSON, and the error is on the standard error, where the warnings are too.

`debussy validate --json`, with one of `workflows` for the pipeline, or one per movement with `split_by_movement: true`:

```json
{
  "ok": false,
  "workflows": [
    {
      "id": "shop_orders",
      "ok": false,
      "tasks": 8,
      "problems": [{"task_id": "...", "message": "..."}]
    }
  ]
}
```

`debussy schema check --json`:

```json
{
  "ok": false,
  "movements": [
    {
      "name": "orders",
      "ok": false,
      "differences": [{"kind": "retyped", "column": "total", "declared": "DECIMAL(10, 2)", "source": "DECIMAL(12, 2)"}],
      "new_columns": [{"column": "email", "source": "VARCHAR(80)"}],
      "new_columns_error": null
    }
  ]
}
```

- `kind` is `missing` (not in the definition, so `declared` is `null`), `retyped`, or `extra` (not in the source, so `source` is `null`).
- `new_columns` are the columns of the source table that the extraction query does not name. They make `ok` false only with `--strict`.
- `new_columns_error` says why the command did not look for new columns, or is `null`.

`debussy env check --json`:

```json
{
  "ok": false,
  "environment": "/path/to/environment.yaml",
  "name": "production",
  "resources": [
    {"state": "missing", "kind": "schema", "name": "my-gcp-project.debussy_raw", "keys": ["raw_dataset"], "error": null}
  ]
}
```

- `state` is `ok`, `missing` or `unknown`: it could not be checked, and `error` says why.
- `kind` is `bucket`, `folder`, `schema`, `file`, `rule` or `spark`, and `keys` are the environment's keys that name the resource. A minor release may add kinds.

The [desktop app](gui.md), `debussy-gui`, is an experiment, and not part of this contract: any release may change it or its command.

### Exit codes

| Code | Meaning |
| --- | --- |
| `0` | Success: the command did what it was asked, every task succeeded, the pipeline is valid, `schema check` found the table definitions as the source, or `migrate --check` found nothing to change. |
| `1` | The command ran and found a failure: a task failed, `validate` found a problem, `env check` found something missing or unknown, `schema check` found a table definition that differs from the source (with `--strict`, also a new column in the source table), `migrate --check` found files to change. |
| `2` | The command could not run: a wrong option or argument, a missing or invalid file, a pipeline or environment that does not load, a source database that cannot be read, a missing extra. |

`src/debussy/interface/cli/errors.py` defines them.

## Environment variables

| Variable | What it does |
| --- | --- |
| `DEBUSSY_ENVIRONMENT_FILE` | The environment file to use. Its folder is the project root. |
| `DEBUSSY__DAGS_FOLDER` | The folder `${DEBUSSY__DAGS_FOLDER}` stands for in pipeline files (`debussy run --root`). |
| `DEBUSSY__LOCAL__HOME` | The local home of `debussy run` (default `.debussy/local` in the project root, the folder of the environment file). |
| `DEBUSSY__CONNECTION__<ID>` | A connection for local runs, as JSON. It wins over a saved one. |
| `DEBUSSY__CONFIG_HOME` | The folder of the user's settings, with the saved connections (default: `~/.config/debussy` on Linux, `~/Library/Application Support/debussy` on macOS, `%APPDATA%\debussy` on Windows). |
| `DEBUSSY__GCP__<ID>`, `DEBUSSY__AWS__<ID>`, `DEBUSSY__AZURE__<ID>` | A cloud connection's settings for local runs, as JSON. |
| `DEBUSSY__NOCLOUD__STORAGE_ROOT`, `DEBUSSY__NOCLOUD__WAREHOUSE` | Run with local folders and a DuckDB file (`debussy run --storage-root`, `--warehouse`). |
| `DEBUSSY__AIRFLOW__USE_PROVIDER_OPERATORS` | `false` runs every cloud action in the task, with `DebussyActionOperator`, even when the provider's operators are installed. |
| `DEBUSSY__ACTIAN__ODBC_DRIVER`, `DEBUSSY__ACTIAN__JDBC_JAR` | The Actian ODBC driver, or a JDBC jar of your own. |
| `DEBUSSY__GCP__SPARK_CONNECTOR_JAR` | A Cloud Storage connector JAR of your own for local Spark. |

Debussy also sets `DEBUSSY__*` variables itself while it loads an environment (`DEBUSSY__ENVIRONMENT`, its name, `DEBUSSY__PROJECT`, `DEBUSSY__RAW_DATASET`...), so that pipeline files can name them. Their names are public; how they are set may change ([ADR-0032](adr/0032-environment-values-are-exported-as-debussy-variables.md), [#139](https://github.com/debussy-labs/debussy/issues/139)). Do not set them yourself.

## Python

Most projects need only the loader. These names are public:

| What | Import |
| --- | --- |
| The version | `debussy.__version__` |
| The Airflow loader | `from debussy.orchestrator.airflow import load_dags` |
| The environment | `from debussy.core.config.environment import ConfigEnvironment` |
| The `pipeline:` section | `from debussy.core.config.pipeline import ConfigPipeline` |
| A pipeline type's config | the classes `COMPOSITION_TYPES` in `debussy.pipeline` names, such as `debussy.pipeline.data_ingestion.config.rdbms.ConfigRdbmsDataIngestion` |
| A movement's parameters | the movement parameter classes of each pipeline type, such as `debussy.pipeline.data_ingestion.config.movement_parameters.RdbmsDataIngestionMovementParameters` |
| The deprecation warning | `from debussy.core.deprecation import DebussyDeprecationWarning` |

The [User's Guide](https://github.com/debussy-labs/debussy/wiki/User's-Guide#pipelines-in-python) shows them at work. Arguments of these classes and functions follow the same rules as YAML keys.

## Extending Debussy

Custom motifs, phrases, movements, compositions, providers and engines build on these:

| What | Import |
| --- | --- |
| The semantic model | `CompositionBase`, `MovementBase`, `PhraseBase` and `MotifBase`, and their protocols, in `debussy.core.model.composition`, `.movement`, `.phrase` and `.motif` |
| The task contract | `debussy.core.contracts.tasks`: `TaskSpec`, `RunContext` |
| Named actions and their params | `debussy.core.contracts.actions.<family>` |
| The neutral table definition | `debussy.core.contracts.table` |
| A provider's, an engine's or a pipeline package's declarations | the constants the docstrings of `debussy.provider`, `debussy.engine` and `debussy.pipeline` list, and `debussy.orchestrator.airflow` for an Airflow integration |
| How Debussy finds them | the entry points below |

A package of your own is found when its distribution is installed next to Debussy and names it in the entry points of its `pyproject.toml`:

```toml
[project.entry-points."debussy.providers"]
acme = "acme_debussy"

[project.entry-points."debussy.airflow_integrations"]
acme = "acme_debussy.airflow"
```

The groups are `debussy.providers`, `debussy.engines`, `debussy.pipelines`, `debussy.orchestrators`, `debussy.task_connections` and `debussy.airflow_integrations` ([architecture](architecture.md#6-provider-registry)). A name, or a declared key such as a warehouse, that two packages give is an error. Pin the Debussy version your package was tested with (`debussy>=2.0,<2.1`).

These are public, but provisional: a minor release may change them while 2.x adds orchestrators, engines and databases. Each change is in the changelog, under "Changed", with what to do. A custom motif that overrides `build()` and creates Airflow operators keeps working on Airflow; to run it with `debussy run` too, define `tasks()` instead.

## Deprecated names

Each of these still works, with a `DebussyDeprecationWarning`, and stops working in 3.0. `debussy migrate` rewrites the YAML and DAG files that use them.

| Deprecated | Use instead |
| --- | --- |
| `dag_parameters`, with `dag_id` and `schedule_interval` | `pipeline`, with `id` and `schedule`; Airflow-only keys under `pipeline.airflow` |
| `ingestion_parameters`, `transformation_parameters`, `extraction_movements` | `movements` |
| `extraction_engine`, `load_engine`, `spark_config`, `dataproc_config`, `dataproc_serverless_config` | `engine` |
| `source_type`, `source_name`, `source_connection`, `secret_manager_uri` | `source: {type, name, connection}` |
| a top-level `description` | `pipeline.description` |
| `data_partitioning.gcs_partition_schema` | `data_partitioning.storage_partition_schema` |
| the `gcp_conn_id` argument of the reverse ETL storage motifs | `storage_conn_id` |
| a table definition without `type_system`, or with `type_system: bigquery` | `type_system: iso`, with [ISO SQL types](#column-types) |
| `dag_parameters=` in Python | `pipeline=ConfigPipeline(...)` |
| `ConfigTransformComposition` in Python (`debussy.pipeline.data_transformation.config`) | `ConfigDbtTransformation` |

The 1.x composition types `reverse_etl_bigquery_to_mysql`, `reverse_etl_bigquery_to_rdbms` and `reverse_etl_bigquery_to_storage` are not aliases: loading one fails with the name to use instead (`reverse_etl_warehouse_to_rdbms` or `reverse_etl_warehouse_to_storage`), and `debussy migrate` rewrites them.

[docs/migration.md](migration.md) explains the upgrade from 1.x.
