# Running pipelines locally

Debussy 2.0 runs pipelines without Airflow. The `debussy` command builds a pipeline with the local orchestrator (`debussy.orchestrator.local`) and runs its tasks one after the other in the current process. The tasks, their ids and their order are the same as in the Airflow DAG, so a pipeline is written once and runs in both places.

Local runs are meant for development, CI, demos and small production jobs that do not need a scheduler. Scheduling, catchup and parallel tasks stay with Airflow.

## Install

```bash
pip install "debussy[gcp]"     # the core, the CLI and the Google Cloud client libraries
pip install "debussy[nocloud]" # the core, the CLI and DuckDB, to run with no cloud at all
```

The base install, `pip install debussy`, has no cloud SDK. GCP pipelines need the `gcp` extra. A task that needs a missing extra fails naming it: `No module named 'google': pip install "debussy[gcp]"`.

Add `mysql`, `postgresql` or `mssql` for the database drivers of RDBMS ingestion with pandas, `spark` (PySpark, which also needs Java) to run the Spark engine on this machine ([RDBMS ingestion with Spark](#rdbms-ingestion-with-spark)), `dbt` (BigQuery) or `dbt-duckdb` for [dbt transformations](#dbt-transformations), and `synthetic` (Faker) for [synthetic data](#synthetic-data).

## Commands

```bash
debussy init environment.yaml
debussy env check [--json]
debussy env create
debussy new project shop
debussy new pipeline shop_orders --source shop_db
debussy schema check pipelines/shop_orders/composition.yaml [--json]
debussy plan pipelines/sales.yaml [--format text|json|tree|mermaid|dot|sql]
debussy validate pipelines/sales.yaml [--json]
debussy run pipelines/sales.yaml --logical-date 2026-11-26
debussy run pipelines/sales.yaml --local
debussy migrate dags/ [--write] [--check] [--diff]
```

- `init` writes a new environment file alone. It is optional for a new project, since `new project` asks the same questions, or uses the file that `init` wrote. It asks for the environment's name (`dev` by default), the platform (`gcp`, `aws`, `azure`, or `none` for local paths and DuckDB), the project, the warehouse and where each layer lives, and, when pipelines use Spark, the Spark runner and its buckets; press Enter to take the default shown. `--set KEY=VALUE` answers a question ahead (`--set project=my-project`), `--no-input` asks nothing, and `--force` overwrites an existing file.
- The environment's `name` is required. It tells one environment from another (`dev`, `production`): `env check` shows it, the log of `debussy run` starts with it, and pipelines read it as `DEBUSSY__ENVIRONMENT`.
- `env check` lists the buckets and warehouse schemas the environment names, and the Spark engine's job files, credentials folder and its expiry rule (each bucket once, with the keys that use it; a prefix inside a bucket is a folder and needs nothing) and says which exist. `env create` lists the missing ones, asks before creating them in the provider's project and region (`--yes` skips the question), and never changes or deletes what exists. A local path is a folder; on DuckDB a schema is created in the warehouse file. A resource that cannot be checked (no credentials, no permission) shows as `unknown` with the reason. Both exit with 1 while something is missing or unknown.
- `new project` creates a project folder, and `new pipeline` a pipeline in it: see [A new project and its pipelines](#a-new-project-and-its-pipelines).
- `schema generate` and `schema check` keep an ingestion's table definitions in step with the source: see [Table definitions from the source](#table-definitions-from-the-source).
- `plan` prints the tasks in the order they run, with their actions and dependencies. `--format` picks another view: `json` (the plan as data, also `--json`), `tree` (the movements, phrases and motifs as a tree in the terminal, tasks numbered in run order; `after` shows only when a task does not simply follow the line above it), `mermaid` (a flowchart that GitHub, the wiki and VS Code draw: paste it in a ```` ```mermaid ```` block) or `dot` (for Graphviz: `debussy plan pipelines/sales.yaml --format dot | dot -Tsvg -o plan.svg`), or `sql` (the query of each table that the pipeline writes from the warehouse, such as the ones Debussy writes for a [data vault](#data-vaults)).
- `validate` loads the pipeline and checks that every task can run locally. It reports the tasks that cannot, with the reason.
- `run` validates, then runs the tasks. Run `debussy run --help` for every option.
- `migrate` rewrites a Debussy 1.x project, or files of a 2.0 pre-release, for 2.0: pipeline YAML files (`composition_type` from their DAG file, `dag_parameters` to `pipeline`, Airflow 3 template names, `DEBUSSY__` variables, the movements key to `movements`, the engine keys (and `dataproc_config`) to `engine`, the source keys to `source`, the top-level `description` into `pipeline`), environment files in the flat layout, and the `airflow_easy_setup` DAG files, replaced by one `load_dags` file (`debussy_dags.py`). It edits the YAML as text, so comments stay. Without `--write` it changes nothing and prints what it would do, `--diff` adds a diff, and `--check` exits with 1 when something would change. It lists what is left by hand (custom code that imports `debussy_concert`, template names with no exact replacement). `--dags-folder` is the folder that `${DEBUSSY_CONCERT__DAGS_FOLDER}` stood for, by default the folder given. See the [migration guide](migration.md).

A pipeline is a YAML file with a `composition_type` key, or a pipeline defined in Python: `path/to/file.py:name` or `package.module:name`, where `name` is a config object or a `(config, composition class)` pair.

Common options:

| Option | Meaning |
| --- | --- |
| `--env FILE` | The environment YAML. Default: `$DEBUSSY_ENVIRONMENT_FILE`, else the nearest `environment.yaml` next to the pipeline or in a parent folder, else in the current folder or a parent (`env check` and `env create` start from the current folder). |
| `--root DIR` | The folder `${DEBUSSY__DAGS_FOLDER}` stands for in the YAML, and where a pipeline's Python functions are found. Default: `$DEBUSSY__DAGS_FOLDER`, else the current directory. Pipelines that name their files with `${DEBUSSY__PIPELINE_FOLDER}` (the folder of the YAML file, as the examples do) need neither. |
| `--logical-date DATE` | The date the run is for, in ISO format. Default: now, in UTC. |
| `--data-interval-start DATE`, `--data-interval-end DATE` | The data interval. Both default to the logical date, so set `--data-interval-end` for windows such as `${PREFIX}_WINDOW_END`. |
| `--param KEY=VALUE` | A run parameter, available in templates as `{{ params.KEY }}`. Numbers and `true`/`false` are typed; everything else is a string. |
| `--run-id ID` | The run id. Default: `local__<start time>`. |
| `--summary FILE` | Where to write the JSON run summary. Default: `runs/<pipeline>/<run id>.json` in the [local home](#the-local-home). |
| `--local` | Run with no cloud in the [local home](#the-local-home): `--storage-root <home>/data/storage` and `--warehouse <home>/data/warehouse.duckdb`, unless those are given. |
| `-q` | Log only warnings and errors. |

`debussy -h` (also `--help`, or `debussy` alone) lists the commands, `debussy <command> -h` shows a command's options, and `debussy -v` (`--version`) prints the version.

Exit codes: 0 when the run succeeded or the pipeline is valid, 1 when it failed or is not valid, 2 for a usage or loading error.

`validate`, `schema check` and `env check` print their result as JSON with `--json`, for scripts and CI: [the fields](contract.md#json-output).

## A new project and its pipelines

```bash
pip install "debussy[nocloud,mysql]"   # the extras of the environment and of the source database
debussy new project shop               # asks the environment's questions, writes ./shop
cd shop
export DEBUSSY__CONNECTION__SHOP_DB='{"type": "mysql", "host": "...", "user": "...", "password": "...", "database": "..."}'
debussy new pipeline shop_orders       # asks the connection and the tables, writes pipelines/shop_orders/
debussy validate pipelines/shop_orders/composition.yaml
```

No command writes a secret, and none overwrites a file without `--force`. What they write is a starting point: review it, it is yours to change.

### `debussy connection`

Instead of a variable in each terminal, save a connection on the machine once, for every project and for the desktop app ([ADR-0058](adr/0058-connections-in-the-system-vault.md)):

```bash
pip install "debussy[vault]"
debussy connection add shop_db --type mysql
debussy connection test shop_db
debussy connection list
debussy connection remove shop_db
```

- `add` asks for what you do not give in an option. It asks for the password without showing it, and has no option for it, since the shell keeps what you type. `--ask KEY` asks for another setting, such as `driver` or `read_only`.
- The password, and each setting given with `--ask`, go to the vault of the system: Keychain on macOS, Credential Locker on Windows, and Secret Service or KWallet on Linux. The id, type, host, port, user, database and path go to `connections.json`, in the [configuration folder of the user](contract.md#environment-variables).
- `DEBUSSY__CONNECTION__<ID>` wins over a saved connection, so CI and containers do not change. `list` says which one a run finds, and never shows a secret.
- On a machine with no vault, such as most servers, nothing is saved: set the variable.
- The vault protects the password from other users, not from other programs of yours. On macOS, another Python, such as one of a new virtual environment, may make the system ask for your permission.

### `debussy new project [folder]`

It asks the questions of `debussy init`, with the same `--set KEY=VALUE` and `--no-input`, and whether the pipelines run on Airflow (`--set airflow=yes`; default `no`). Without a folder it asks the project's name. When there is an `environment.yaml` in the folder of the project, or in the current one, it asks whether to use it, and then asks nothing else about the environment: an `init` before it is not lost. In another folder, the project gets a copy. `--no-input` uses it too, unless a `--set` says something of the environment. A folder that has other files needs `--force`, which keeps an existing README and adds to an existing `.gitignore`. It writes:

```
shop/
├── environment.yaml       # as debussy init writes it, or yours
├── pipelines/
├── dags/debussy_dags.py   # with airflow=yes: one DAG per pipeline (load_dags)
├── .gitignore             # .debussy/
└── README.md              # the next commands
```

### `debussy new pipeline <id>`

It runs anywhere in a project and writes `pipelines/<id>/` in its root. `--type` is `rdbms_ingestion`, `bigquery_ingestion`, `sql_transformation`, `dbt_transformation`, `data_vault`, `dimensional_model`, `reverse_etl_warehouse_to_rdbms`, `reverse_etl_warehouse_to_storage` or `synthetic_to_rdbms`; without it, it asks. `--schedule` (default `@daily`; `none` for no schedule) and `--start-date` (default today) fill the `pipeline` section. With `--no-input` it asks nothing, and an answer with no default fails with the option that gives it. Everything is asked and read before the first file is written.

**An `rdbms_ingestion`** is written from the source, over its read-only connection:

- `--source` is the connection: an id (`DEBUSSY__CONNECTION__<ID>`, whose JSON has a `type`) or a secret URI.
- The tables: `--tables orders,sales.items`, or the ones you choose from the source's list. `--schema` names their schema. With `--no-input` and no `--tables`, every table.
- Each table is loaded incrementally by a timestamp column: `updated_at`, `last_update`, `modified_at`, `last_modified` or `created_at`, else the first timestamp. It asks for another one, or `full`. A table without a timestamp gets a full load.
- It writes a movement per table, with the extraction query and the partitions, and its [table definition](#table-definitions-from-the-source). A schedule that runs more than once a day gets partitions by hour, so that a run does not replace the one before it. One that runs more than once an hour gets a warning, since its runs share a partition.

**A `bigquery_ingestion`** reads tables and queries of BigQuery into an environment whose warehouse is BigQuery:

```bash
debussy new pipeline sales --type bigquery_ingestion \
  --movement orders --table other-project.shop.orders \
  --movement totals --query-file totals.sql
```

- Each `--movement` has a `--table`, a `--query` or a `--query-file`. The columns for its table definition come from a dry run, which reads no row and costs nothing. `--columns "id bigint, name varchar(100)"` gives them instead, without connecting, such as for a query with a template in it.
- A `--table` is loaded incrementally by a timestamp column, as the ones of an `rdbms_ingestion`. A query is loaded whole.
- `--connection` is the connection that reads BigQuery, the same for every movement. The default is the one of the environment's platform.

**A [`sql_transformation`](#sql-transformations)** is written from the raw tables of an ingestion, from your own SQL, or from both:

```bash
debussy new pipeline shop_trusted --type sql_transformation \
  --from-pipeline shop_orders \
  --movement orders --key order_id \
  --movement customer_orders --query-file customer_orders.sql
```

- `--from-pipeline` is an ingestion of the project, by its id or its YAML file. Each of its raw tables gets a movement, whose `SELECT` names the columns of the table definition, in the warehouse's SQL. The command does not connect to the warehouse.
- **The last version of each row**: a raw table keeps what every load brought. When each load brings the whole table, the `SELECT` reads the last one. After incremental loads, it keeps the last row of each key: the primary key that the source declares, read over the ingestion's read-only connection. `--key A,B` gives another one, after a `--movement` with the table's name or, for every table, before the first `--movement`. When the source declares none, or cannot be read, the command asks, and proposes a column such as `id` or `order_id`. With `--no-input` it does not guess: the `SELECT` gets a `TODO` and reads every version.
- Any other `--movement` is a table from your SQL, such as a join or a metric, with `--query` or `--query-file`. One with the name of a raw table replaces its `SELECT`.
- `--destination` is the table to write. The default is the movement's name in the trusted dataset, `${DEBUSSY__TRUSTED_DATASET}`.
- Each `SELECT` is written to its own file, `sql/<movement>.sql`; a `--query-file` is copied there. The order of the movements is not asked: it comes from the SQL.
- The two pipelines do not wait for each other: give this one a `--schedule` after the ingestion ends.

**A [`dbt_transformation`](#dbt-transformations)** runs a dbt project that exists:

```bash
debussy new pipeline shop_marts --type dbt_transformation --dbt-project dbt/shop
```

- `--dbt-project` is the folder with its `dbt_project.yml`. The movement gets the name of the project. To run more than one, or one in parts, give each a `--movement NAME`, with its own options.
- `--profiles-dir` is the folder with `profiles.yml`. The default is the project's folder when the file is there, else dbt's own, `~/.dbt`.
- `--target` and `--select` are the ones of `dbt run`.

**A [`data_vault`](#data-vaults) or a [`dimensional_model`](#dimensional-models)** is written from the keys of the source, with no language model involved:

```bash
debussy new pipeline shop_star --type dimensional_model --from-pipeline shop_orders

debussy new pipeline shop_vault --type data_vault --from-pipeline shop_orders --from-pipeline crm
debussy new pipeline shop_star --type dimensional_model --from-vault shop_vault
```

- `--from-pipeline` is an ingestion of the project, once for each one. The command reads the primary and foreign keys of its tables, over the ingestion's read-only connection, from SQLite, MySQL, PostgreSQL and SQL Server. It reads no row.
- **What the source does not declare is proposed from the names of the columns**: `id` or `order_id` as the key of `orders`, and `customer_id` as a reference to `customers`, also between two ingestions, since no database declares a key of another one. The command asks to confirm each one. With `--no-input`, it is written with a `TODO`: check it, since a wrong key loses rows. The same happens when the source cannot be read.
- **For a vault**, a primary key gives a hub and a satellite, a foreign key a link, and a table whose key is made of foreign keys a link of many to many. With several ingestions, the command asks for the name of what each key is of: give the same one to the clients of a system and the customers of another, when their keys mean the same.
- **For a star schema**, it asks which tables are facts and which are dimensions. It proposes as facts the ones that refer to others and have numbers, or that no other refers to. A dimension that a fact reaches in more than one way gets a `TODO`. The header of a fact, such as `orders` of `order_items`, is proposed as neither: its key goes to the fact as a degenerate dimension, with its columns, and the fact still reaches the dimensions of the header. It is a header when its name begins the one of the fact, when it refers to other tables, and when no other table refers to it. Name it among the dimensions to have one of it.
- A table with no key of one column is left out, with a comment that says so.
- `--from-vault` is a `data_vault` of the project, by its id or its YAML file, for a star schema that reads it.

**A reverse ETL** is written from a template, in the SQL of the environment's warehouse. The query is yours, and the pipeline keeps its rows with the run's date and reads the last ones back, so a run sends one version of its date's rows ([ADR-0022](adr/0022-backend-neutral-reverse-etl-idempotent-per-run-date.md)). Name each movement with `--movement NAME`; the options after it are its own, and the ones before the first `--movement` are of all:

| Option | Meaning |
| --- | --- |
| `--query SQL`, `--query-file FILE`, `--table TABLE` | What to send: a warehouse query, a file with one, or a whole table. |
| `--destination-type TYPE` | The destination database (`mysql`, `postgresql`...) or storage (`gcs`, `s3`, `sftp`, `local`...). |
| `--destination WHERE` | `<schema>.<table>`, or the storage's folder. For `gcs` and `local` it is a file; a folder gets the name of the movement's file. |
| `--connection ID` | The destination's connection id. |
| `--format FORMAT`, `--delimiter TEXT` | For a storage: `CSV` (default, with `,`) or `PARQUET`. |

```bash
debussy new pipeline crm_customers --type reverse_etl_warehouse_to_rdbms \
  --destination-type mysql --connection crm \
  --movement customers --table debussy_refined.customers --destination crm.customers \
  --movement orders --query-file orders.sql --destination crm.orders
```

The destination gets every column of `extraction_query_from_temp`, `execution_date` and `load_ts` included: a table that exists must have them, or list the columns in that query. Create the table of a database with a primary key: Debussy then updates the rows it has already sent, while a table without one, such as the one it creates when there is none, gets them again.

**[Synthetic data](#synthetic-data)** (`synthetic_to_rdbms`) is written from the tables you name, and runs as it is:

```bash
debussy new pipeline shop_data --type synthetic_to_rdbms \
  --destination-type postgresql --connection shop_write \
  --movement customers --columns "name varchar(100), email varchar(200)" \
  --movement orders --columns "total decimal(10,2), status varchar(20)" \
    --references customers --rows 5000 --per-day 80 \
  --movement order_items --columns "quantity int" --references orders --per-parent 1-5
```

| Option of a `--movement` | Meaning |
| --- | --- |
| `--columns "NAME TYPE, ..."` | Its columns, with ISO types. The keys, `created_at` and `updated_at` are added to them. |
| `--references A,B` | The movements it has a foreign key to. Its own name is a reference to the same table. |
| `--key NAME` | The primary key, a sequence. Default: `customer_id` for `customers`. |
| `--rows N`, `--per-day N` | The rows at the start (default 1,000), over the year before `--start-date`, and the new ones of a day (default 0). |
| `--per-parent N-M` | Instead of the two above: how many rows each row of the first `--references` has, such as `1-5` items for each order, created with it. |

`--destination-type` and `--connection` are the database it writes to, the same for every table. Without a `--movement` it asks for the tables one by one. Each column gets a first generator by its name and its type, such as an e-mail for `email`. The ones marked `TODO`, such as the values of `status`, are provisional. For listed rows, seasons or updates, edit the YAML.

## Table definitions from the source

- `debussy schema generate <pipeline> [--movement NAME] [--force]` writes each movement's table definition at its `raw_table_definition`, or at `table_schemas/<movement>.yaml` next to the pipeline when it has none, and prints the key to add. An existing file is kept unless `--force`.
- `debussy schema check <pipeline> [--movement NAME] [--strict] [--json]` compares the table definitions with the source, and lists the missing, extra and retyped columns of each movement, and the new ones of its source table. It exits with 0 when they match and 1 when they differ, so CI can run it; with 2 when the pipeline or the source cannot be read. A new column alone exits with 0, or with 1 with `--strict`.

They read `rdbms_ingestion` pipelines, whose source is a database. The database describes the result of the extraction query for the pipeline's first day, without reading a row, in a read-only session. SQL Server has none: it only describes the query, but grant its user only `SELECT`.

A definition has `type_system: iso`, the columns of the query with their ISO types ([Column types](contract.md#column-types)), then the partition keys and `_hash_key`. A column that is never null is `REQUIRED`, and its comment in the database is its `description`. A type is never narrowed: one that needs a choice, such as a `numeric` without a precision, is written as `VARCHAR` with a `# TODO` comment and a warning, and a type that the environment's warehouse cannot hold keeps its name, with the same comment and warning.

`check` reports a column as retyped when its declared type does not hold every value of the source's. So a wider type of your own (`DECIMAL(12, 2)` for a `DECIMAL(10, 2)`) matches, and so does the one you chose for a `# TODO`. It does not compare `constraint`, `description` or the columns Debussy adds.

`check` also reports as new a column of the source table that the extraction query does not name:

```
orders: ok
  new      email (VARCHAR(80)): in the source table, not in the extraction query
```

To ingest it, add it to the query and run `debussy schema generate` with `--force`, or add it to the table definition by hand. To leave it out on purpose, such as personal data, name it in a comment of the query, and `check` no longer reports it:

```sql
SELECT id, customer, total
-- left out: email, phone
FROM orders
```

`/* left out: email, phone */` is the same. Use it when the YAML folds the query into one line (`extraction_query: >`), where a `--` would comment out the rest of the query.

It looks for new columns when the query is a plain `SELECT` from one table, as `debussy new pipeline` writes it. For a query with a `JOIN`, a `UNION`, a `GROUP BY`, a `WITH` or a subquery in its `FROM`, or a table whose columns the user may not all read, it says that it did not, and the exit code does not change.

What each database says differs:

- **SQLite** gives a type only to a column straight from a table: an expression gets a `# TODO`.
- **MySQL** and **PostgreSQL** are read with the drivers of their extras (PyMySQL and psycopg 3). A PostgreSQL `numeric` expression has no precision: cast it in the query.
- **Ingres** gives the comments, and tells an `INGRESDATE` from a timestamp, only for a query of one table.

### Table and column descriptions

A table definition can tell a reader what one row represents and what a value measures. For example, in a movement's `raw_table_definition` file a table and one of its fields might look like this.

```yaml
type_system: iso
description: One row per paid order
fields:
  - name: amount
    data_type: BIGINT
    description: Order amount in US cents
```

Debussy applies descriptions when it creates or updates a table on BigQuery, DuckDB or Actian. A blank string requests no change. Keep descriptions you need in the definition. Replacing a warehouse table or its schema can discard comments added in the warehouse itself.

**Generate a definition.** For a plain query of one table, `debussy new pipeline` and `debussy schema generate` take its comment from the source catalog when available. On PostgreSQL, `FROM ONLY public.orders` uses the comment on `public.orders`. A join or subquery does not supply a table description. Review generated text before committing it, especially if the source has private notes. SQLite has no catalog comments.

**Read comments on every run.** By default the movement uses only its definition. To fill missing descriptions from the catalog without putting them in the file, opt in on an individual `rdbms_ingestion` movement.

```yaml
movements:
  - name: orders
    descriptions: source
    # Keep the movement's query, table definition and partitioning here.
```

After the load, a task on the local orchestrator or Airflow reads the source metadata with the source connection and updates the raw table. The task needs the source's Python driver even for a Spark extraction. It refreshes source descriptions when they change. A description already in the definition, including a generated one, takes precedence. Omit that key to follow the source again.

Only enable this for comments suitable for everyone who can read the warehouse. Missing catalog access or a failed comment lookup produces a warning and leaves the load in place. Actian takes up to 1,600 bytes per comment, which is fewer characters in a text with accents. BigQuery takes 16,384 for a table and 1,024 for a column. Debussy shortens longer text with a warning.

## The local home

Local runs keep their files in one folder, `.debussy/local` in the project root, or the folder `DEBUSSY__LOCAL__HOME` names. The project root is the folder of `DEBUSSY_ENVIRONMENT_FILE`, else of the nearest `environment.yaml` in the current folder or a parent, so a command run from any folder of a project uses the same files. Outside a project it is the current directory. The first run creates the folder:

```
.debussy/local/
├── data/               # the data of local runs
│   ├── storage/        # cloud storage with no cloud: gs://<bucket>/<path> is storage/<bucket>/<path>
│   ├── warehouse.duckdb  # the DuckDB warehouse
│   └── sources/        # source databases, such as the examples' sakila.db
├── runs/               # the JSON summary of each run, runs/<pipeline>/<run id>.json
└── cache/jars/         # JARs the local Spark runner downloads, such as the Cloud Storage connector
```

`debussy run --local` uses its storage and warehouse, a run without a warehouse in the environment uses them too (with a warning), and `debussy init --set platform=none` puts the layers' folders under its `data/storage/`: a bucket written as `.debussy/local/...` is in the local home wherever that is. Keep `.debussy/` out of commits.

A pipeline names its own files (schemas, a dbt project) with `${DEBUSSY__PIPELINE_FOLDER}`, the folder of the YAML file, so it runs from anywhere without `--root`.

## How a run works

- Templated task params are rendered with Jinja and Airflow's names: `logical_date`, `data_interval_start`, `data_interval_end`, `run_start` (also `dag_run.start_date`), `run_id`, `ts_nodash`, `params`, `ti.xcom_pull(task_ids=...)` and more.
- A task's return value is passed on to later tasks, by task id (`ti.xcom_pull`) and by name within the motif (`result_of()`).
- A failed task is retried as many times as its `retries` say (`--retry-delay` waits between attempts).
- `run_start` is when the run started. Build raw vault paths with it rather than `dag_run.start_date`: on Airflow it comes from the movement's `begin_dag` task, so it survives clearing tasks of a finished run, and locally `--resume` keeps it.
- After the first failure no other task runs, except `always_run` tasks such as a cluster cleanup. This is stricter than Airflow, where a task after a successful cleanup would still run.
- Logs are `key=value` lines on the `debussy.run` logger, and the JSON summary records every task's state, attempts, times, result and error.

## Partial reprocessing

```bash
debussy run pipelines/sales.yaml --only '*.LoadMotif.*'
debussy run pipelines/sales.yaml --from DataIngestionMovement_film.IngestionSourceToRawVaultStoragePhrase
debussy run pipelines/sales.yaml --resume .debussy/local/runs/sales/<run id>.json
```

- `--only TASK` runs only the matching tasks, and `--from TASK` runs the matching tasks and everything after them. Both take task ids or patterns and can be repeated. The other tasks are skipped.
- `--resume SUMMARY` continues an earlier run with its dates, `run_start`, run id, params and task results, so the rerun writes to the same partitions. Without `--only` or `--from` it reruns the tasks that did not succeed. The summary is updated in place.

## Google Cloud

The warehouse actions on BigQuery (`warehouse.create_table`, `update_table`, `load`, `query`, `extract`, see [The warehouse](#the-warehouse)) and the Spark actions on Dataproc (the `dataproc` and `dataproc_serverless` runners, see [RDBMS ingestion with Spark](#rdbms-ingestion-with-spark)) run with the Google Cloud client libraries (`debussy.provider.cloud.gcp`), from the `gcp` extra. On Airflow, the platform's `connection_id` names an Airflow connection (the Google provider's `gcp_conn_id`); set `"use_legacy_sql": false` in its extra, since the Google provider's BigQuery operators read that setting from the connection and warn while it is missing (Debussy's queries use GoogleSQL either way):

```bash
export AIRFLOW_CONN_GOOGLE_CLOUD_DEBUSSY='{"conn_type": "google_cloud_platform", "extra": {"project": "my-project", "key_path": "/keys/debussy.json", "use_legacy_sql": false}}'
```

Locally the connection id selects the credentials:

- `DEBUSSY__GCP__<CONN_ID>`, the connection id in upper case, holding a JSON object with any of `project`, `key_path` (a service account key file) and `location`:

  ```bash
  export DEBUSSY__GCP__GOOGLE_CLOUD_DEBUSSY='{"project": "my-project", "key_path": "~/keys/debussy.json"}'
  ```

- Otherwise Application Default Credentials (`gcloud auth application-default login` or `GOOGLE_APPLICATION_CREDENTIALS`), with the project from `GOOGLE_CLOUD_PROJECT` or the credentials.

## AWS and Azure

The platform may also be AWS or Azure: the environment's `platform` names the cloud of every bucket, and bucket values carry no scheme.

```yaml
platform: {type: aws, connection_id: aws_debussy, region: us-east-1}
# buckets: my-company-debussy/raw_vault -> s3://my-company-debussy/raw_vault

platform: {type: azure, connection_id: azure_debussy, account: mystorageaccount}
# buckets: debussy/raw_vault (container/path) -> abfss://debussy@mystorageaccount.dfs.core.windows.net/raw_vault
```

S3 runs with boto3 (`debussy[aws]`, `debussy.provider.cloud.aws`) and ADLS Gen2 (a storage account with hierarchical namespace) with the Azure libraries (`debussy[azure]`, `debussy.provider.cloud.azure`). On Airflow the connection id is an `aws` or `adls` Airflow connection (`debussy[airflow-aws]`, `debussy[airflow-azure]`). Locally it selects:

- `DEBUSSY__AWS__<CONN_ID>`: a JSON object with any of `aws_access_key_id`, `aws_secret_access_key`, `aws_session_token`, `profile_name`, `region_name` and `endpoint_url`; otherwise boto3's default chain (`AWS_*` variables, `~/.aws`, the instance role).
- `DEBUSSY__AZURE__<CONN_ID>`: a JSON object with `account_key`, `sas_token`, or a service principal (`tenant_id`, `client_id`, `client_secret`); otherwise `DefaultAzureCredential` (`az login`, a managed identity).

BigQuery reads only Cloud Storage, so an AWS or Azure platform needs another warehouse: [Actian](#the-actian-warehouse) reads all three, and DuckDB runs locally. Spark jobs run with the `local` runner for now (EMR comes next); it adds Hadoop's `hadoop-aws` or `hadoop-azure` package, matching the installed PySpark, and passes the credentials to the job in its environment, never on the command line or on disk (for ADLS, `DefaultAzureCredential` has no Hadoop equivalent, so give it a key, a SAS token or a service principal). `debussy env create` creates S3 buckets with the staged credentials' expiry rule and ADLS containers; on Azure the expiry rule is a storage account setting (lifecycle management, prefix `<staging folder>/debussy/credentials/`), which `env check` reports as missing.

Other clouds of a multi-cloud company go under `providers`, by a name you choose (`partner_aws: {type: aws, connection_id: aws_partner}`): they never hold the platform's buckets, and a URI of their storage (`s3://partner/in`) uses their connection.

## The warehouse

Motifs describe their tables, loads, queries and extracts as warehouse actions (`warehouse.create_table`, `warehouse.update_table`, `warehouse.load`, `warehouse.query`, `warehouse.extract`) with neutral params (`debussy.core.contracts.actions.warehouse`). The warehouse they run on is the environment's `warehouse` (`warehouse: {type: duckdb}` in the environment YAML, or `ConfigEnvironment(warehouse=Warehouse(type=...))` in Python):

```yaml
warehouse: {type: bigquery}   # or duckdb, actian
```

Without one, a local run uses DuckDB, with the file `.debussy/local/data/warehouse.duckdb` and, unless `--storage-root` is set, the storage folder `.debussy/local/data/storage`, and logs a warning: *No warehouse configured: using the local DuckDB file .debussy/local/data/warehouse.duckdb and the storage folder .debussy/local/data/storage. Set the environment's warehouse to one of: actian, bigquery, duckdb.* An Airflow DAG without one fails to build (*No warehouse configured: set the environment's warehouse to one of: actian, bigquery, duckdb.*), since a DuckDB file on a worker's disk would lose the data.

- `bigquery` builds the BigQuery requests: on Airflow the Google provider's operators, locally the client libraries.
- `duckdb` runs DuckDB SQL on a database file (`debussy.provider.cloud.nocloud.duckdb.warehouse`), `.debussy/local/data/warehouse.duckdb` unless `--warehouse FILE` names another one. `--warehouse` also picks DuckDB over the environment's warehouse. On Airflow, DuckDB declares no operators, so its actions run in the task with `DebussyActionOperator`; a DuckDB file takes one writer at a time, so keep it for development.
- `actian` runs Actian SQL on the Actian Data Platform Warehouse or the Actian Analytics Engine (`debussy.provider.platform.actian.data_platform.warehouse`), over the warehouse's own `connection_id` (ODBC or JDBC, as [Ingres sources](#rdbms-ingestion-with-pandas)); see [the Actian warehouse](#the-actian-warehouse).

Each provider declares the warehouses it implements, so adding one (Redshift, Snowflake...) needs no change to the core or the orchestrators: `debussy.routing.warehouse` explains the steps.

The SQL of a pipeline is written in its warehouse's dialect: a reverse ETL `extract_query` for DuckDB is DuckDB SQL and names tables `<dataset>.<table>`. A reverse ETL's `extraction_query_from_temp` can also be the path of a `.sql` file, such as `${DEBUSSY__PIPELINE_FOLDER}/extract.sql`: `{reverse_etl_table_uri}` is replaced in the file, and Jinja is written with single braces (`{{ logical_date }}`).

### The Actian warehouse

The buckets stay on the platform: Cloud Storage, S3 or ADLS Gen2. The warehouse is a service of its own, so it gives its own connection ([`examples/environment_actian.yaml`](../examples/environment_actian.yaml)):

```yaml
platform: {type: gcp, connection_id: google_cloud_debussy, project: my-gcp-project}
# or {type: aws, connection_id: aws_debussy, region: us-east-1}
# or {type: azure, connection_id: azure_debussy, account: mystorageaccount}
warehouse: {type: actian, connection_id: actian_warehouse, catalog: my-database}
```

`actian_warehouse` is a connection id (locally `DEBUSSY__CONNECTION__ACTIAN_WAREHOUSE`, on Airflow an Airflow connection with the keys of `debussy.provider.platform.actian.connection` in its extra) or a secret URI. The catalog is the database. An Actian schema belongs to a user (one per user and database, named as the user), so the layers' datasets cannot be schemas of their own: every table lives in the schema of the connection's `user`, and its dataset, without the `debussy_` of the examples' names, prefixes its name (`debussy_raw.film_actor` is `"<user>"."raw__film_actor"`; a dataset `raw` would give the same name). Actian creates that schema with the user's first table, so `debussy env create` creates the `debussy_partitioning` table; the user needs the right to create tables. A query or reverse ETL SQL names the tables as on any warehouse (`debussy_raw.film_actor`, `${DEBUSSY__RAW_DATASET}.film_actor`, `{reverse_etl_table_uri}`): an unquoted `<dataset>.<table>` or `<catalog>.<dataset>.<table>` after `FROM`, `JOIN`, `INTO`, `UPDATE`, `TABLE` or `USING` is rewritten to the user's schema. A quoted name (`"other_user"."t"`) is left as written. `DEBUSSY__PROJECT` comes from the platform (none on AWS and Azure).

- Tables: `VARCHAR`, `JSON` and `GEOGRAPHY` columns are `VARCHAR(4000)` (declare a longer one as `VARCHAR(n)`, up to 32000); nested and repeated columns, and decimals of more than 38 digits, are not supported ([column types](contract.md#column-types)). Actian partitions by hash, so a table's time partitioning is kept in the schema's `debussy_partitioning` table, and a load into a partition first deletes that time range.
- Loads: the warehouse reads the raw vault's Parquet files itself, through a temporary external table (`CREATE EXTERNAL TABLE ... USING SPARK`, with `REFERENCE` `gs://...`, `s3a://...` for S3, or `abfss://...`); the Hive partition values of the path become constants. It needs read access to the bucket: on the Actian Data Platform, give the warehouse's cloud storage credentials access to the raw vault bucket.
- The raw vault's folders cannot hold a `:` or a space: Actian reads them through Hadoop, which fails with `Relative path in absolute URI`, so `warehouse.load` refuses such a path with a message saying so. The examples' `storage_partition_schema` writes `%Y-%m-%d %H:%M:%S`; for Actian write the timestamps as `%Y-%m-%dT%H-%M-%S` (and `%z` stays), for example `_ts_window_start={{ data_interval_start.strftime('%Y-%m-%dT%H-%M-%S') }}`. The load reads them back as `2006-02-15 00:00:00`. BigQuery and DuckDB take either form, but a BigQuery pipeline that types these columns as `TIMESTAMP` needs the default form.
- Queries are Actian SQL (`CURRENT_TIMESTAMP`, not `now()`).
- Extracts read the rows over the connection and write the files with the platform's credentials (`DEBUSSY__STORAGE_CONNECTION_ID`), as BigQuery shards them (`<name>-000000000000.parquet`), 100,000 rows per file.
- On Airflow, no provider has Actian operators: the actions run in the task (`DebussyActionOperator`), so the workers need the driver (the Actian Client for ODBC, or Java for JDBC). On Cloud Composer neither can be installed; run Actian pipelines locally or on an Airflow you manage.
- dbt transformations on Actian are not supported yet: there is no dbt adapter for Actian. Use a [`sql_transformation`](#sql-transformations).

## RDBMS ingestion with pandas

An `rdbms_ingestion` pipeline without Spark settings uses the pandas extraction engine (`debussy.engine.pandas`; `engine: pandas`, the default). The extraction query runs in the task's own process, gets the same `_hash_key` column as the Spark job, and is written to the raw vault as one file (the `rdbms.to_storage` action; its `file_format` is `parquet`, the only format the raw vault loads today). Locally it runs with SQLAlchemy (`debussy.engine.pandas.rdbms`). On Airflow it is `RdbmsToStorageOperator`, which reads with the Airflow hook of the source's type (`debussy[airflow-mysql]`, `airflow-postgresql`, `airflow-mssql`, or `apache-airflow-providers-sqlite`) and writes with the Google provider's `GCSHook`; without that provider it logs a warning and reads with SQLAlchemy, as local runs do. Both write the same file. Pipelines with `engine: spark` use [the Spark engine](#rdbms-ingestion-with-spark).

`source.connection` (formerly `source_connection` or `secret_manager_uri`, which still work) says where the source connection is, as a JSON object (`debussy.connections`):

| Value | Read from |
| --- | --- |
| `projects/<project>/secrets/<name>` | Secret Manager, latest version |
| `env:<VARIABLE>` | an environment variable |
| `file:<path>` | a file |
| a connection id | locally `DEBUSSY__CONNECTION__<ID>` (the id in upper case), else a [saved connection](#debussy-connection); on Airflow, an Airflow connection |

On Airflow, a secret becomes an Airflow connection for the duration of the task (an `AIRFLOW_CONN_<ID>` variable of the task's own process), so the provider's hook can read it; nothing is stored in Airflow.

The object has `url` (a SQLAlchemy URL), or `host`, `port`, `user`, `password` and optionally `database` (default: `source.name`) and `driver`. The default drivers are `mysql+pymysql`, `postgresql+psycopg`, `mssql+pymssql`, and `sqlite` (with `{"path": "file.db"}`). The whole query result is held in memory.

**Read-only extraction.** The extraction query runs in a read-only session, so a statement that writes fails instead of changing the source: `SET TRANSACTION READ ONLY` for PostgreSQL and MySQL, `PRAGMA query_only = ON` for SQLite, `SET SESSION READ ONLY` for Ingres. SQL Server has no such session: Debussy logs a warning, and the database user should have only `SELECT`. That user is the real protection; the read-only session is a second one. To run a query that needs a session that can write, set `"read_only": false` in the connection object (Debussy logs a warning on every run). The pandas engine only: the Spark engine wraps the query in a subquery (a statement other than `SELECT` fails), and the Airflow operator reads with the source's Airflow hook, which Debussy does not put in read-only mode.

**Ingres** (`source.type: ingres`: Ingres, Actian X, Vector and the Actian Data Platform) is read without SQLAlchemy, through a DB-API connection (`debussy.provider.platform.actian.connection`, which lists the keys). It reads over ODBC (`debussy[actian]`, pyodbc, with the Actian Client's ODBC driver installed) or JDBC (`debussy[actian-jdbc]`, JPype, with Java 17 or 21; the `iijdbc` jar is downloaded once from Maven Central, or named by `jar`). Without a `driver` key in the connection, it uses ODBC when it is installed here, else JDBC, with a warning saying why ODBC was skipped (`debussy.connections.drivers`); `"driver": "odbc"` or `"jdbc"` forces one. A login or network error never falls back to the other driver. The macOS client's ODBC driver is x86_64 only, so on Apple Silicon Python the fallback picks JDBC. `port` is the Ingres Net port (ODBC) and `jdbc_port` the Data Access Server's (JDBC and Spark); the defaults, 27832 and 27839, are the Actian Data Platform's and Vector's, an Ingres instance `II` listens on 21064 and 21071. On Airflow no provider has an Ingres hook, so the operator reads as local runs do, with the Airflow connection's fields and its extra (`jdbc_port`, `driver`...). See [`examples/data_ingestion/ingres_sakila_ingestion`](../examples/data_ingestion/ingres_sakila_ingestion).

## RDBMS ingestion with Spark

With `engine: spark`, the extraction runs as a Spark job: `src/debussy/engine/spark/rdbms_to_storage.py`, which reads the query over JDBC, adds the same `_hash_key` as the pandas engine, casts the columns to the raw table's types (as the pandas engine does: SQLite returns timestamps as text, which BigQuery would refuse) and writes Parquet to the raw vault. Where the job runs is the Spark runner, chosen in the environment, so the same pipeline runs on a laptop, in CI or on a cluster:

```yaml
# environment.yaml
engines:
  spark:
    runner: dataproc            # dataproc, dataproc_serverless or local; default: the platform's
    staging_bucket: my-gcp-project-debussy/staging
    artifact_bucket: my-gcp-project-debussy/artifacts
    options: {}                 # the runner's settings shared by every pipeline
```

```yaml
# the pipeline
source:
  type: mysql
  name: sakila
  connection: projects/my-gcp-project/secrets/debussy_mysql_dev
engine:
  type: spark
  options:                      # the runner's settings for this pipeline
    machine_type: n1-standard-2
    num_workers: 0
    subnet: subnet-cluster-services
    parallelism: 60
```

| Runner | Runs the job | Needs |
| --- | --- | --- |
| `dataproc` | on a Dataproc cluster started for the job and deleted after it (`spark.start`, `spark.submit`, `spark.stop`) | the `gcp` provider; options `subnet`, `machine_type`, `num_workers`, `parallelism` (or a whole `cluster_config`) |
| `dataproc_serverless` | as a Dataproc Serverless batch | the `gcp` provider; option `subnet`, optionally `service_account` and `runtime_version` |
| `local` | with `spark-submit --master local[*]` on the machine that runs the task | `pip install "debussy[spark]"` and Java 17 or 21; reads the job file of the installed package; reads and writes the buckets themselves, or the storage root with `--local` |

`engine` keys with `type: spark` (`engine: spark` alone takes the defaults): `runner` (overrides the environment's), `options`, `packages` (Maven coordinates, such as the JDBC driver `org.postgresql:postgresql:42.4.0`), `jar_file_uris`, `properties` (Spark settings) and `main_file_uri` (another job file). Motifs emit the neutral actions `spark.start`, `spark.submit` and `spark.stop` (`debussy.core.contracts.actions.spark`); each provider declares its runners (`SPARK_RUNNERS`, `debussy.routing.spark` explains how to add one, such as EMR or Databricks). On Airflow the Dataproc runners use the Google provider's operators, and the local runner runs in the task.

**The JDBC driver.** Spark needs the database's JDBC driver: add its Maven coordinate to `engine.packages`. Debussy adds none, so the pipeline picks the version. A job without it fails with a message saying so. Spark downloads `packages` from Maven Central with Ivy, into `~/.ivy2.5.2`; where Maven Central refuses the machine or is slow (CI runners, a proxy), set `DEFAULT_ARTIFACT_REPOSITORY` to a mirror, such as Google's `https://maven-central.storage-download.googleapis.com/maven2/`, which Spark reads in its place. The JARs that Debussy downloads itself (`iijdbc`, the Cloud Storage connector) come from Maven Central and are checked against a SHA-256.

| Database | `group:artifact` (add `:<version>`) |
| --- | --- |
| MySQL | `com.mysql:mysql-connector-j` |
| PostgreSQL | `org.postgresql:postgresql` |
| SQL Server | `com.microsoft.sqlserver:mssql-jdbc` |
| SQLite | `org.xerial:sqlite-jdbc` |
| Ingres, Actian X, Vector, Actian Data Platform | `com.ingres.jdbc:iijdbc` |

**The JDBC URL** comes from the connection: `host`, `database` and the port, which is `jdbc_port` when the connection has one, else `port` (the database's entry, `debussy.routing.rdbms`). They differ only where the database serves JDBC on another port: Ingres' Data Access Server, `jdbc_port` (default 27839), while `port` is the Ingres Net port of ODBC. `jdbc_options` is appended to the URL as written, with the database's own separator: `?useSSL=true` (MySQL), `?sslmode=require` (PostgreSQL), `;encrypt=true` (SQL Server), `;encryption=on` (Ingres).

**Cloud storage from a laptop.** With a storage root (`--local`, `--storage-root`), the local runner reads and writes `gs://...` under it. Without one, the job reads and writes the buckets themselves: Dataproc ships the Cloud Storage connector, the PySpark of `pip` does not, so the runner adds it (the provider declares it in `SPARK_STORAGE`, `debussy.provider.cloud.gcp.dataproc.connector`). The connector's shaded JAR is downloaded once from Maven Central into `<local home>/cache/jars/` (`DEBUSSY__GCP__SPARK_CONNECTOR_JAR` names a JAR of your own instead), and the job uses the credentials of the environment's `connection_id`: the `key_path` of `DEBUSSY__GCP__<CONN_ID>`, else Application Default Credentials. `engine.properties` override the connector's settings. So `composition_spark.yaml` with a GCP environment writes the raw vault in Cloud Storage and loads BigQuery from a laptop.

**On Windows.** Hadoop needs `winutils.exe` there to use local files, and Apache does not publish it. Without a `HADOOP_HOME` variable, the local runner adds a file system for Hadoop that does not need it ([`hadoop-bare-naked-local-fs`](https://github.com/globalmentor/hadoop-bare-naked-local-fs), downloaded once from Maven Central). With one, Hadoop uses the files in its `bin` folder. Java is the only thing to install.

**The job files.** `debussy env create` uploads the job files to `{artifact_bucket}/debussy/<version>/spark/`, and pipelines run the copy of the installed version. The local runner needs no copy (its `artifact_bucket` is optional).

**The source credentials.** The job never calls Secret Manager or any other service: a `stage_credentials` task reads `source.connection` (Secret Manager, `env:`, `file:` or a connection id, as for pandas) and writes the connection to a temporary file, `{staging_bucket}/debussy/credentials/<pipeline id>/<run id>/<movement>/<token>.json`; the job reads it, and `delete_credentials` deletes it after the job, even when the job failed. `debussy env create` also adds a lifecycle rule to the staging bucket that deletes files under `debussy/credentials/` after one day, in case a deletion did not run, keeping the bucket's other rules; `debussy env check` checks the folder and the rule.

The old keys still work, with a deprecation warning, until 3.0: `extraction_engine` and `spark_config` are `engine`, `extraction_engine: dataproc` is `spark`, and `dataproc_config` (or `dataproc_serverless_config`) is the `dataproc` (or `dataproc_serverless`, with `type: serverless`) runner's options, with `pyspark_script` as `main_file_uri`.

[`examples/data_ingestion/sqlite_sakila_ingestion/composition_spark.yaml`](../examples/data_ingestion/sqlite_sakila_ingestion/composition_spark.yaml) runs with the local runner and no cloud; CI runs it on every change.

## Reverse ETL to a database

The last task of a `reverse_etl_warehouse_to_rdbms` pipeline (`storage.to_rdbms`) loads the exported file into the destination table. The file is Parquet (`output_config: {format: PARQUET}`, recommended: it keeps the column types and NULLs) or CSV. On Airflow it is `StorageToRdbmsOperator`, which writes with the Airflow hook of the destination connection (`debussy[airflow-mysql]`, `airflow-postgresql`, `airflow-mssql`); without that provider it logs a warning and writes as local runs do, with the Airflow connection's credentials. Locally it runs with pandas (`debussy.engine.pandas.reverse_etl`). It reads the file from Cloud Storage, or from the storage root with no cloud, and upserts the rows by the table's primary key with SQLAlchemy (`MERGE` on SQL Server). The movement's `destination_type` names the database: `mysql`, `postgresql`, `sqlite` or `mssql` (or `sqlserver`); [`examples/reverse_etl/bigquery_to_sqlite`](../examples/reverse_etl/bigquery_to_sqlite) writes to a SQLite file. `destination_uri` is `<table>` or `<schema>.<table>`; SQLite has no schemas, so there `<schema>` is the file `<schema>.db` next to the database file, attached under that name and created on first use ([`examples/reverse_etl/duckdb_to_sqlite`](../examples/reverse_etl/duckdb_to_sqlite) writes `reverse_etl.films_per_actor`). A table without a primary key gets plain inserts, and a table that does not exist is created from the file's columns. In a CSV file, empty fields are NULL and BigQuery timestamps (`... UTC`) become datetimes.

**Large tables.** The warehouse may export the result as many files (`<file_name>-*.<ext>`), and the load reads them one at a time, in batches of the movement's `batch_size` rows (50,000 by default), each upserted and committed on its own: memory holds one batch. A run that fails halfway leaves the batches already committed; a rerun upserts them again, but a table without a primary key gets them twice, so give the destination one. For atomic loads and parallel writes, use [the Spark load engine](#reverse-etl-to-a-database-with-spark).

`destination_connection_id` names the destination, as `source.connection` does (`debussy.connections`):

| Value | Read from |
| --- | --- |
| a connection id | locally `DEBUSSY__CONNECTION__<ID>` (the id in upper case), a JSON object, else a [saved connection](#debussy-connection); on Airflow, an Airflow connection |
| `env:<VARIABLE>`, `file:<path>`, `projects/<project>/secrets/<name>` | a secret, as for `source.connection`; on Airflow it becomes a connection for the duration of the task |

The JSON object has the keys of the source secrets: `url`, or `type` (default: the `destination_type`), `host`, `port`, `user`, `password` and `database`. For example:

```bash
export DEBUSSY__CONNECTION__MYSQL_DEV='{"type": "mysql", "host": "localhost", "user": "app", "password": "...", "database": "test"}'
```

## Reverse ETL to a database with Spark

With `engine: spark`, the load runs as a Spark job on the environment's Spark runner, as [the RDBMS ingestion with Spark](#rdbms-ingestion-with-spark) does: `src/debussy/engine/spark/storage_to_rdbms.py` reads the exported Parquet files and writes them over JDBC into a staging table, `<table>__dby_<id>` next to the destination, with parallel connections. Then `rdbms.merge` moves the staging rows into the destination in one transaction, by its primary key (`INSERT ... SELECT ... ON DUPLICATE KEY UPDATE` on MySQL, `ON CONFLICT` on PostgreSQL and SQLite, `MERGE` on SQL Server; plain inserts without a key; a missing destination is created with the staging table's columns), and `rdbms.drop_table` drops the staging table, whatever the outcome. A failed run leaves the destination as it was.

```yaml
composition_type: reverse_etl_warehouse_to_rdbms
engine:
  type: spark
  packages: [com.mysql:mysql-connector-j:9.1.0]
  write_partitions: 8
```

`engine` takes the ingestion's keys (`runner`, `options`, `packages`, `jar_file_uris`, `properties`, `main_file_uri`) and `write_partitions`, the number of parallel JDBC connections (SQLite always gets one). The movement's `batch_size` is the rows per JDBC insert round trip. The Spark load reads Parquet only (`output_config: {format: PARQUET}`). The destination's credentials are staged for the job as the ingestion's source credentials are (`credentials.stage`, `credentials.delete`). On Airflow, `rdbms.merge` and `rdbms.drop_table` are `MergeTableOperator` and `DropTableOperator`, with the destination's Airflow hook. On a cluster runner (Dataproc), the database must be reachable from the cluster's network.

[`examples/reverse_etl/duckdb_to_sqlite_spark`](../examples/reverse_etl/duckdb_to_sqlite_spark) runs with the local runner and no cloud; CI runs it on every change.

## Reverse ETL to storage

The last task of a `reverse_etl_warehouse_to_storage` pipeline (`storage.to_storage`) copies the exported file to its destination. The movement's `destination_type` is:

| `destination_type` | `destination_uri` | Airflow (from Cloud Storage) | Credentials |
| --- | --- | --- | --- |
| `gcs` | the object, `gs://<bucket>/<name>` | `GCSToGCSOperator` | `destination_connection_id`, which must also read the exported file |
| `sftp` | the remote folder; the file keeps its name | `GCSToSFTPOperator` (`debussy[airflow-sftp]`) | the platform's storage connection reads, `destination_connection_id` is the SFTP connection |
| `local` | a file path on the machine that runs the task | `GCSToLocalFilesystemOperator` | the platform's storage connection reads |
| `s3` | the folder `s3://<bucket>/<folder>`; the file keeps its name | `GCSToS3Operator` (`debussy[airflow-aws]`) | the platform's storage connection reads, `destination_connection_id` is the AWS connection |
| `azure_blob` | the folder `wasbs://<container>@<account>.blob.core.windows.net/<folder>`; the file keeps its name | `GCSToAzureBlobStorageOperator` (`debussy[airflow-azure]`) | the platform's storage connection reads, `destination_connection_id` is the Azure Blob Storage connection |
| `adls` | the folder `abfss://<file system>@<account>.dfs.core.windows.net/<folder>`; the file keeps its name | `StorageToStorageOperator` (`debussy[airflow-azure]`) | the platform's storage connection reads, `destination_connection_id` is the Azure Data Lake Storage Gen2 connection |

Where no provider has a transfer operator (`adls`, or any destination when the platform is AWS or Azure, so the exported file is not in Cloud Storage), Debussy's `StorageToStorageOperator` copies the file with the providers' hooks: it downloads it with the source's hook and uploads it with the destination's. It copies between any two of Cloud Storage, S3, Azure Blob Storage, Azure Data Lake Storage Gen2, SFTP and a local path.

A provider of another distribution adds a type by declaring it in `STORAGE_DESTINATIONS` (see the docstring of `debussy.provider`). Its `destination_uri` is a folder. On Airflow, a type that no Airflow integration declares in `STORAGES` runs the provider's own copy in the task.

`azure_blob` runs on Airflow only for now (`debussy validate` says so). Locally it is `debussy.routing.storage.copy_file`: Cloud Storage and S3 copies run in the cloud (or under the storage root with no cloud), S3 and ADLS uploads use boto3 (`debussy[aws]`) and the ADLS Gen2 library (`debussy[azure]`), and SFTP uploads use paramiko (`debussy[sftp]`). The SFTP connection is a JSON object with the keys of Airflow's SSH connections: `host`, `port`, `user`, `password`, and optionally `private_key`, `private_key_passphrase`, `key_file` and `no_host_key_check` (by default the host must be in the system's known hosts):

```bash
export DEBUSSY__CONNECTION__PARTNER_SFTP='{"host": "sftp.example.com", "user": "etl", "password": "..."}'
```

## SQL transformations

A `sql_transformation` pipeline writes tables from the ones already in the warehouse, with SQL alone: no dbt project, no extra. Each movement writes one table, from a `SELECT` that may join any others (the `warehouse.query` action), so it runs on every warehouse, locally and on Airflow ([ADR-0047](adr/0047-sql-transformations-run-on-the-warehouse-without-dbt.md)).

```yaml
composition_type: sql_transformation
name: shop_trusted
pipeline: {id: shop_trusted, schedule: "@daily", start_date: {year: 2026, month: 1, day: 1}}
movements:
  - name: customers
    query: SELECT customer_id, name FROM ${DEBUSSY__RAW_DATASET}.customers
    destination_table: ${DEBUSSY__TRUSTED_DATASET}.customers
  - name: customer_orders
    query_file: customer_orders.sql
    destination_table: ${DEBUSSY__TRUSTED_DATASET}.customer_orders
    partitioning: {type: time, field: order_date, granularity: DAY}
```

| Key of a movement | What it is |
| --- | --- |
| `name` | Letters, digits, `_` and `-` |
| `query` or `query_file` | The `SELECT`, or a file with it, whose path is relative to the pipeline's folder. Both take the pipeline's templates (`{{ logical_date }}`) and variables (`${DEBUSSY__RAW_DATASET}`, `${NAME\|default}`) |
| `destination_table` | `<schema>.<table>`; add the catalog in front for one that is not the environment's |
| `partitioning` | Optional: the time partitioning, with the keys of a table definition. A run then writes one partition |
| `depends_on` | Optional: a list of movements to run after, for what the SQL does not show |

- **The order comes from the SQL.** A movement whose SQL names the `destination_table` of another runs after it, wherever they are in the YAML; the others may run at the same time on Airflow. `debussy plan` shows the order. Debussy looks for the names, quoted or not, outside strings and comments, and does not parse the SQL: a table read through a view, or named by a `{{ }}` template, needs `depends_on`. A table of the pipeline named without its schema gets a warning.
- **A run replaces, and never appends**, so running it again is safe. Without `partitioning` it replaces the whole table, with the columns the `SELECT` has now. With it, it replaces the partition of the run's logical date, so the `SELECT` must give the rows of that date only (`WHERE order_date = DATE '{{ ds }}'`), and a new column has to be added to the table first. A query that fails leaves the table as it was.
- **The SQL is in the warehouse's dialect.** Debussy does not translate it, so another warehouse may need other SQL.
- **A raw table keeps every version of a row** that incremental loads brought. To keep the last one, number them by the table's key: `ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, _ts_ingestion DESC)`, and take the number 1.
- `debussy validate` refuses movements that depend on each other in a cycle (or on the table they write), an unknown name in `depends_on`, two movements that write the same table, and `pipeline.split_by_movement: true` when there are dependencies.
- Data tests, views, merges and incremental models are left out: dbt does them.

For a data vault or a star schema, declare the model instead, and Debussy writes the SQL: see [Data vaults](#data-vaults) and [Dimensional models](#dimensional-models). A `sql_transformation` is for the other tables, and may read theirs. [`retail_monthly_sales`](../examples/data_transformation/retail_monthly_sales) does, with SQL that runs on DuckDB, BigQuery and Actian; CI runs it on DuckDB, on both orchestrators.

[`debussy new pipeline --type sql_transformation`](#debussy-new-pipeline-id) writes a first version from the raw tables of an ingestion.

## Data vaults

A `data_vault` pipeline declares a data vault, and Debussy writes its SQL: which raw tables have which business keys, how the keys relate, and what each source says about them. It becomes the movements of a [`sql_transformation`](#sql-transformations), one for each table, so it runs on every warehouse, locally and on Airflow, with no dbt and nothing else to install ([ADR-0054](adr/0054-models-are-declared-and-debussy-writes-their-sql.md)). Its keys are provisional in 2.0: a minor release may change them.

Use one when several systems know the same customers or products and have to be reconciled, or when you need the history of what each one said. For a single source, a [star schema](#dimensional-models) alone is simpler.

```yaml
composition_type: data_vault
name: shop_data_vault
pipeline: {id: shop_data_vault, schedule: "@daily", start_date: {year: 2026, month: 1, day: 1}}
prefix: shop_
updated_at: updated_at
sources:
  crm_customer: {keys: {customer: id, address: address_id}}
  store_sale: {keys: {sale: sale_id, customer: client_code}}
  store_country: {}
links:
  sale: {from: store_sale, keys: [sale, customer], driving: [sale]}
  customer_address: {from: crm_customer, keys: [customer, address], driving: [customer]}
satellites:
  customer: {from: crm_customer, key: customer, columns: [name, email]}
  sale: {from: store_sale, key: sale, columns: {total: amount, sold_at: created_at}}
reference_tables:
  country: {from: store_country, key: code, columns: [name]}
```

| Key | What it is |
| --- | --- |
| `sources` | The raw tables, by name. `keys` maps each business key to its column in that table. `updated_at` is the one of that table, or `null` for none |
| `links` | Keys that relate, two or more, `from` a source that has them. `driving` names the keys that have one of the others at a time: a sale has one customer. Without it, all the combinations are valid, as between films and actors |
| `satellites` | What a source says about a `key`, or about the keys of a `link`. `columns` is a list, or `{new name: column}` |
| `reference_tables` | Codes and their descriptions, as they are now |
| `references` | Optional, in a satellite or a reference table: `{column: reference table}`, for the columns that hold the code of one. A [dimensional model](#dimensional-models) follows them |
| `updated_at` | Optional: the column with the source's time of each version of a row, in every source |
| `table_definitions` | Optional: the folder of the raw tables' definitions, `<raw table>.yaml`, or a list of folders, relative to the pipeline's. For files with shorter names, as `debussy new` writes them, `{how the raw tables' names begin: folder}`, such as `{mysql_shop: ../shop_orders/table_schemas}` for `orders.yaml`. `debussy validate` then refuses a column that a table does not have |
| `prefix`, `dataset` | Optional: how the names of the tables begin, and their dataset (`DEBUSSY__TRUSTED_DATASET` by default) |

Debussy writes these tables. The column of a key is its name with `_id`, such as `customer_id`:

| Table | Rows | Columns besides the keys |
| --- | --- | --- |
| `hub_<key>` | One for each value of the key, from every source that has it | `load_date` and `record_source` of the first time it was seen |
| `link_<name>` | One for each combination of its keys | `load_date` of the first time, `record_source` and, with `driving`, `is_current`: the combination that the driving keys have now |
| `sat_<name>` | One for each change of its columns | The columns, `version_number` from 1, `load_date`, `source_updated_at` (with an `updated_at`) and `record_source` |
| `ref_<name>` | One for each code | The columns |

- **Hubs are not declared**: a key that a source has is a hub. The same key in two sources must be the same number or code for the same thing.
- **A key has one column.** Keys made of several columns are not supported yet: join them in one with a `sql_transformation` first.
- **The versions are ordered** by `updated_at` when there is one, then by when they were loaded, so loading an old day again does not make its rows the newest. A value that goes back to what it was is a new version. A row with no `updated_at` is older than the ones that have it.
- **A row whose key is null is left out**, of a link too when one of its keys is null: a sale with no customer has no row in the link.
- **A run builds everything again** from the raw tables, which have to keep the history (`_ts_ingestion` is their load time). It does not notice the rows that were deleted in the source.
- **The keys are the ones of the sources, not hashes**, so the tables join with no function.
- A mistake in the YAML, such as a link with a key that its source does not have, fails in `debussy validate`, and the message says where it is.
- `debussy plan <pipeline> --format sql` prints the SQL. For a table that the model cannot describe, add a `sql_transformation` that reads the vault.

[`debussy new pipeline --type data_vault`](#debussy-new-pipeline-id) writes a first version from the keys of the sources.

[`sakila_data_vault`](../examples/sakila_company/data_transformation/sakila_data_vault) is a whole one, from three systems, with rows to try it on DuckDB.

## Dimensional models

A `dimensional_model` pipeline declares the dimensions and the facts of a star schema, and Debussy writes the SQL: the last version of each row and the joins from each fact to its dimensions ([ADR-0054](adr/0054-models-are-declared-and-debussy-writes-their-sql.md)). It becomes the movements of a [`sql_transformation`](#sql-transformations), so it runs on every warehouse, locally and on Airflow. Its keys are provisional in 2.0: a minor release may change them.

It reads tables, or a [data vault](#data-vaults). With one source, start from its raw tables:

```yaml
composition_type: dimensional_model
name: shop_star_schema
pipeline: {id: shop_star_schema, schedule: "@daily", start_date: {year: 2026, month: 1, day: 1}}
prefix: shop_
updated_at: updated_at
sources:
  customers: {table: crm_customers, key: customer_id}
  products: {table: crm_products, key: product_id}
  orders: {table: crm_orders, key: order_id, references: {customer_id: customers}}
  items: {table: crm_order_items, key: item_id, references: {order_id: orders, product_id: products}}
dimensions:
  customer: {from: customers, columns: [customers.name, customers.segment]}
  product: {from: products, columns: {product_name: products.name}}
facts:
  sales:
    from: items
    dimensions: [customer, product]
    where: orders.status <> 'cancelled'
    columns:
      order_date: {sql: CAST(orders.created_at AS DATE)}
      quantity: items.quantity
      amount: {sql: items.quantity * products.price}
```

| Key | What it is |
| --- | --- |
| `sources` | The tables, with a name for the model. `table` is a raw table, or `<dataset>.<table>` for any other, which must have one row for each `key`. `references` maps each foreign key to the source it names. `updated_at` is the one of that raw table |
| `data_vault` | In place of `sources`: the YAML file of a `data_vault` pipeline, relative to this one's folder |
| `dimensions` | `from` is the source that has one row for each member. Over a vault, `key` is its business key, and `through` the links to follow |
| `facts` | `from` is the source whose rows are the facts: one row for each of its keys. Over a vault, `key` and `through`, and `keys` for the business keys to have with no dimension, such as the number of an order (degenerate dimensions). `dimensions` are the ones it points to. `where` keeps only the rows for which the condition is true |
| `columns` | `{name: table.column}`, or a list of `table.column`. A list for one name, such as `email: [crm.email, store.email]`, takes the first that is not null. `{sql: ...}` is an expression, with the columns named `table.column` |
| `updated_at`, `table_definitions` | Optional, with `sources`, as in a [data vault](#data-vaults) |
| `prefix`, `dataset` | Optional: how the names of the tables begin, and their dataset (`DEBUSSY__REFINED_DATASET` by default) |

It writes `dim_<name>` and `fact_<name>`. The key of a dimension is its name with `_id`, such as `customer_id`, in the dimension and in the facts.

- **A join never multiplies the rows of a fact.** It goes from the table with the foreign key to the one it names, and as far as needed: a column of `customers` in `sales` comes through `orders`. What cannot be reached so is refused, and so is a table reached in two ways, such as a billing and a shipping address: declare it twice in `sources`, with two names.
- **A fact may arrive before its dimension.** The dimension also has the keys that only the facts know, with the other columns empty and `is_inferred` true. The next run fills them in, when the source has the row. So the sale stays, and a join of the two tables does not lose it.
- **A dimension has the current values.** One with history is not supported yet: `history` is refused.
- **An expression is in the warehouse's dialect**: it is sent as it is, besides the names of its columns.
- **A run builds everything again.** `debussy plan <pipeline> --format sql` prints the SQL.

Over a vault, a table of the model is a satellite or a reference table, and `through` lists the links in the order to follow them. Each one goes from its `driving` keys to the others, so a link with none is refused. When two links give the same key, the first one does:

```yaml
composition_type: dimensional_model
name: shop_star_schema
pipeline: {id: shop_star_schema, schedule: "@daily", start_date: {year: 2026, month: 1, day: 1}}
data_vault: ../shop_data_vault/composition.yaml
dimensions:
  customer: {key: customer, columns: [customer.name, customer.email]}
facts:
  sale:
    key: sale
    through: [sale]
    dimensions: [customer]
    columns: {total: sale.total}
```

To read the columns of a reference table, the satellite that has its code says so in the vault, with `references: {country_code: country}`.

[`debussy new pipeline --type dimensional_model`](#debussy-new-pipeline-id) writes a first version from the keys of a source, or from a vault.

Two examples, which CI runs on DuckDB, on both orchestrators:

- **One source**: [`retail_star_schema`](../examples/data_transformation/retail_star_schema), over the raw tables of a shop.
- **Several sources to reconcile**: [`sakila_star_schema`](../examples/sakila_company/data_transformation/sakila_star_schema), over the vault of [`sakila_data_vault`](../examples/sakila_company/data_transformation/sakila_data_vault), which joins the stores in MySQL, the film catalog in PostgreSQL and the CRM and billing in SQL Server. Both are part of [`sakila_company`](../examples/sakila_company), which goes from the three databases to the star schema and back to the CRM.

## dbt transformations

A `dbt_transformation` pipeline runs `dbt run` on its dbt project (the `dbt.run` action, `debussy.engine.dbt`). dbt runs in a subprocess, never imported, so it can live in another virtual environment: set `dbt_bin` to its `dbt`. Debussy supports dbt 1.x (1.10 and later; 1.12 is the current release).

```bash
pip install "debussy[dbt]"         # dbt-core and dbt-bigquery
pip install "debussy[dbt-duckdb]"  # dbt-core, dbt-duckdb and DuckDB, with no cloud
```

- dbt runs in the project's folder (`dir`). Its output goes to the run's log, and a failure fails the task. Its logs, compiled files and packages go to `<local home>/dbt/<movement>/` (`DBT_LOG_PATH`, `DBT_TARGET_PATH` and `DBT_PACKAGES_INSTALL_PATH`, as on Airflow). Ctrl-C stops dbt too: it gets SIGINT, so it cancels its queries, and is killed if it has not ended 30 seconds later.
- `vars` are the pipeline's `vars` plus the run's values, as text: `logical_date`, `data_interval_start`, `data_interval_end`, `ds`, `ds_nodash`, `ts`, `ts_nodash`, `ts_nodash_with_tz`, `run_id`, `run_start` and `dag_id`. Dates are in ISO format (`2022-01-01T00:00:00+00:00`), so `{{ var('logical_date') }}` reads the same as on Airflow, which passes its whole context.
- `select` chooses the models. `models`, its deprecated name, is merged into it (`--models` is deprecated in dbt 1.x). `data` and `schema` must be left out: they were `dbt test` flags that dbt 1.0 removed, and the pipeline fails to load with them.
- The profile can leave out what Debussy knows; Debussy then gives dbt a private copy of `profiles.yml` (mode `0600`, removed when dbt ends) with it filled in:
  - BigQuery (`type: bigquery`): a `method: service-account-json` target runs with `method: service-account` and the key file of the warehouse connection (`key_path` in `DEBUSSY__GCP__<CONN_ID>`), or with `method: oauth` (Application Default Credentials) when it has none. A target with no `project` gets the connection's. On Airflow, the operator puts the connection's key in the target, as before.
  - DuckDB (`type: duckdb`): a target with no `path` gets the run's warehouse file (`--warehouse`, `--local`, or the local home's). Debussy opens and closes the file in each of its own tasks, so it is free when dbt opens it. dbt-duckdb names the database after the file (`warehouse`), not the environment's catalog: name tables `<schema>.<table>`. A relative `path` is relative to the dbt project's folder (`dir`), where dbt runs.
- DuckDB takes one writer at a time: if another program has the warehouse file open (a DuckDB UI or shell, DBeaver), dbt fails with "Could not set lock on file". Close it and run again.
- Debussy runs `dbt run` only: the tests of the project (`tests:` in its YAML files, and the `tests/` folder) do not run in the pipeline. Run `dbt test` or `dbt build` in the project's folder to check them. Running them from the pipeline, model by model, is planned with the transformation engines of 2.1 ([#121](https://github.com/debussy-labs/debussy/issues/121)).

[`examples/data_transformation/duckdb_sakila_transformation`](../examples/data_transformation/duckdb_sakila_transformation) runs dbt-duckdb on the tables the SQLite ingestion loads; CI runs it on every change. [`sakila_transformation`](../examples/data_transformation/sakila_transformation) is the BigQuery one.

## Synthetic data

A `synthetic_to_rdbms` pipeline fills a database with data that looks real, for demos, workshops and tests: related tables with primary and foreign keys, a history, and new rows and changes on every run. An ordinary `rdbms_ingestion` then reads it as any other source. It needs the `synthetic` extra and writes to SQLite, MySQL, PostgreSQL or SQL Server (`target.type`: `sqlite`, `mysql`, `postgresql`, `mssql`) through the driver of that database (`pip install "debussy[synthetic,postgresql]"`). Its YAML keys are provisional in Debussy 2.0 ([contract](contract.md#pipeline-files)).

```yaml
composition_type: synthetic_to_rdbms
name: shop
target: {type: postgresql, name: shop, connection: env:SHOP_WRITE_CONNECTION}
generator: {seed: 42, locale: en_US}
pipeline:
  id: shop
  schedule: "@daily"
  start_date: {year: 2026, month: 1, day: 1}
  airflow: {catchup: true}
movements:
  - name: customers
    description: The people who buy in the shop.
    primary_key: [customer_id]
    volume: {initial: 1000, history: 365d, per_day: 20}
    columns:
      - {name: customer_id, type: BIGINT, generator: {sequence: {}}}
      - {name: name, type: VARCHAR(100), generator: {faker: name}}
      - {name: created_at, type: TIMESTAMP, generator: {created_at: {}}}
  - name: orders
    primary_key: [order_id]
    foreign_keys:
      - {columns: [customer_id], references: {movement: customers, columns: [customer_id]}}
    volume: {initial: 5000, per_day: {poisson: {lam: 80}}}
    columns:
      - {name: order_id, type: BIGINT, generator: {sequence: {}}}
      - {name: customer_id, type: BIGINT, generator: {reference: {zipf: {a: 1.2}}}}
      - {name: total, type: "DECIMAL(10, 2)", generator: {lognormal: {mean: 3.5, sigma: 0.8}}}
      - {name: created_at, type: TIMESTAMP, generator: {created_at: {}}}
      - {name: updated_at, type: TIMESTAMP, generator: {updated_at: {}}}
    updates:
      fraction_per_window: 0.02
      columns: {total: {regenerate: true}}
```

[`examples/data_generation/sqlite_retail_generation`](../examples/data_generation/sqlite_retail_generation) is a complete one, with the ingestion that reads it, and [`docs/schemas/synthetic_to_rdbms.schema.json`](schemas/synthetic_to_rdbms.schema.json) lists every key. [`debussy new pipeline --type synthetic_to_rdbms`](#debussy-new-pipeline-id) writes a first version from the names of your tables and columns.

**The database.** Give the pipeline a database of its own and a user that may create tables in it, with another connection than the ingestion's. The first task creates the tables, with their keys, indexes and `NOT NULL`, and writes each `description` as a comment (SQLite has none). A table that exists gets its new columns, which have to be nullable and in no foreign key; other changes need a new table.

**Volume.** `initial` rows are written by the first run, with a `created_at` spread over the `history` before `start_date`. Each run adds the rows of its data interval, at a rate `per_minute`, `per_hour` or `per_day`: a mean, or `{poisson: {lam: ...}}` around it. `seasonality` weighs the hours of the day (`hour_of_day`, 24 weights), the days of the week (`weekday`, 7 weights from Monday) and the months (`month`, 12 weights from January). `growth: 0.5` makes half more rows each year: the rate is the one at `start_date`, with less before it and more after it. Both shape the history too.

**Rows for each parent.** With `volume: {per_parent: {movement: orders, values: [1, 2, 3], weights: [5, 3, 2]}}`, each order has from 1 to 3 rows, which are created with it and have its `created_at`. `poisson: {lam: 2}` instead of `values` draws any number. The table needs one foreign key to that movement, with the generator `{reference: {}}`, and the generator `position` numbers the rows of each parent from 1. The two may be the primary key. A row that joins its parent later is not generated.

**Listed rows.** A table that does not grow, such as a list of categories, has `rows` instead of `volume`: a list in the YAML, or `{file: categories.csv}`, a CSV file with a header whose path is relative to the pipeline's. A column without a `generator` takes the field of its name, and an empty cell is a null. The other fields are not written, and a reference can use one as the weight of each row: `{reference: {weights: weight}}`. All the rows exist from the first run, whatever their dates, and there are at most 10,000, since every task that needs them carries them.

```yaml
- name: categories
  primary_key: [category_id]
  rows:
    - {category_id: 1, name: Toys, weight: 3}
    - {category_id: 2, name: Books, weight: 1}
  columns:
    - {name: category_id, type: BIGINT}
    - {name: name, type: VARCHAR(50)}
```

**Generators.** Each column has one, except those of listed rows:

| Generator | Value |
| --- | --- |
| `sequence` | The number of the row: `start` (1), `start` + `step`... |
| `faker` | A [Faker](https://faker.readthedocs.io) provider: `name`, or `{provider: ..., args: {...}}`, in the `locale` of the pipeline. The values come from a pool of 10,000 per column |
| `choice` | One of `values`, by its `weights` |
| `uniform`, `normal`, `lognormal`, `poisson`, `zipf` | A number of that distribution |
| `reference` | A key of the table that the column's foreign key names; `{zipf: {a: ...}}` makes a few rows get most of the references, and `{weights: <field>}` is for listed rows |
| `created_at`, `updated_at` | When the row was created, or last changed, in UTC |
| `constant` | The same value on every row; `null` too |
| `position` | The place of the row among the ones of its parent, from 1 |
| `callable` | What a [Python function](#python-functions) of your own returns |

`round`, `min` and `max` adjust a number, `unique: true` makes a text different on every row, and `null_fraction` leaves some rows without a value.

**Changes.** `updates` changes a fraction of the older rows in each run: `transitions` moves a value to one of the ones listed for it, and `regenerate` draws a new one. `soft_deletes` writes the time of the deletion in a column. Both set `updated_at`, which an incremental ingestion reads. No row is deleted.

**Runs.** The data depends only on the YAML and its `seed`, on both orchestrators. This is what it asks for:

- The schedule is regular (`@daily`, `@hourly`, every 15 minutes...), and every interval runs, in order, from `start_date`: on Airflow, set `catchup: true`, and locally give `--data-interval-start` and `--data-interval-end`.
- **The first ingestion of a generated source is a full load**, since the initial rows have dates before its first window. The following ones can be incremental. [`examples/data_ingestion/sqlite_retail_ingestion`](../examples/data_ingestion/sqlite_retail_ingestion) does both with one query.
- Running an interval again writes the same rows. After an older one, run the ones that follow it again too: it takes the rows it writes back to that moment.
- After a change to the seed, a volume or a generator, empty the tables with the parameter `reset` and start from the first interval: `debussy run shop.yaml --param reset=true ...`. It deletes every row of the pipeline's tables.
- A pipeline with foreign keys builds one workflow (no `split_by_movement`), and a table can reference itself but not be part of a cycle.
- Another version of Faker may give other values for the same seed: pin it if they have to stay.

**Speed.** Writing 100,000 rows of five columns took from 2 to 3 seconds on SQLite, and on MySQL 8.4 and PostgreSQL 17 in local containers. SQL Server 2022 took 40 seconds, since its upsert is one `MERGE` per row. Its driver also keeps only the milliseconds of a time.

### Python functions

For a value that follows from others, or a rule that no generator has, name a function of your own:

```yaml
- {name: created_at, type: TIMESTAMP, generator: {created_at: {}}}
- name: deliver_on
  type: DATE
  generator:
    callable: {function: "shop.generators:deliver_on", params: {most_days: 10}}
```

```python
def deliver_on(random, row, most_days):
    return row["created_at"].date() + timedelta(days=random.randint(1, most_days))
```

- It is called once per row with a [`random.Random`](https://docs.python.org/3/library/random.html), a dictionary with the columns declared **before** its own, and the `params`. A time in the row is in UTC, and has no time zone in a `TIMESTAMP`.
- **Draw from that generator only.** It is seeded for the row, so every run gives the same data. The current time, a file that changes or another random generator would break that, with no error.
- It may return `None`: the column accepts nulls. A value that the column's type cannot hold fails the task, except for decimal places it has no room for.
- It cannot make a primary key. When an update changes a row it is called again, so its value follows the change; with `regenerate`, it gets other random numbers.
- The module has to be importable where the task runs: from an installed package, or from the DAGs folder (`--root` in `debussy run`). `debussy validate` checks only the form of the name.
- **A pipeline file runs the functions it names**, so give it the same trust as a DAG file.

[`examples/data_generation/sqlite_orders_generation`](../examples/data_generation/sqlite_orders_generation) has four of them, with listed rows, rows for each parent and growth.

## With no cloud

With the `nocloud` extra (`debussy.provider.cloud.nocloud`), a GCP pipeline can run with no cloud at all, without the `gcp` extra:

```bash
debussy run pipeline.yaml --local
debussy run pipeline.yaml --storage-root .debussy/lake --warehouse .debussy/warehouse.duckdb
```

- `--storage-root DIR` (`DEBUSSY__NOCLOUD__STORAGE_ROOT`) reads and writes the buckets as folders under `DIR`: `<scheme>://<bucket>/<path>` (`gs://`, `s3://`...) as `DIR/<bucket>/<path>`.
- `--warehouse FILE` (`DEBUSSY__NOCLOUD__WAREHOUSE`) runs the warehouse actions on a DuckDB file (see [The warehouse](#the-warehouse)). A table `<catalog>.<schema>.<table>` (on BigQuery, `<project>.<dataset>.<table>`) is the DuckDB table `<schema>.<table>`. The file is attached under the environment's catalog (`warehouse.catalog`, else the provider's project, else `local`), so queries name tables `<schema>.<table>`, or `<catalog>.<schema>.<table>` as the pipeline builds them (`{reverse_etl_table_uri}`), which a schema whose name DuckDB also uses for a catalog, such as `temp`, needs. A catalog that is not a plain identifier, such as a GCP project with dashes, cannot be written unquoted in DuckDB SQL: set `warehouse.catalog`, or name tables `<schema>.<table>`.
- `--local` sets both to the [local home](#the-local-home). Tables keep their columns and time partitioning, and external tables are views over their Parquet files. Loads read Parquet files with Hive partitions, write modes and one partition at a time. Queries run DuckDB SQL into a table, and extracts write CSV, Parquet or JSON files with `COPY ... TO`.

[`examples/data_ingestion/sqlite_sakila_ingestion`](../examples/data_ingestion/sqlite_sakila_ingestion) walks through it: SQLite, Parquet files in a folder, DuckDB. CI runs it on every change.

## What runs only on Airflow

`debussy validate` names the tasks the local orchestrator cannot run. Today these are:

- Reverse ETL to Azure Blob Storage (`destination_type: azure_blob`).
- The BigQuery ingestion examples, whose source is a BigQuery query, need BigQuery.
