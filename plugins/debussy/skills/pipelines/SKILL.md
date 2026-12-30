---
name: pipelines
description: Create, check, run and fix data pipelines with Debussy, the framework behind the `debussy` command. Use when the user wants to ingest tables from a database (MySQL, PostgreSQL, SQL Server, SQLite, Ingres) into a warehouse (DuckDB, BigQuery, Actian), transform the raw tables into clean ones, joins and metrics with SQL, send warehouse data to a database, a bucket or an SFTP server (reverse ETL), generate synthetic data in a database for a demo or a test, start a Debussy project, or work on a project that has a Debussy environment.yaml or a composition.yaml with composition_type.
---

# Debussy pipelines

Debussy builds data pipelines from YAML files and runs them on this machine (`debussy run`) or on Airflow. Drive it with the `debussy` command: it writes the files, checks them and runs them. Edit what it writes; do not write a pipeline from memory.

## Rules

1. **Never ask for a password, a key or a connection string, and never read one.** The user stores the connection; you only use its id. Do not print a `DEBUSSY__CONNECTION__*`, `DEBUSSY__GCP__*`, `DEBUSSY__AWS__*` or `DEBUSSY__AZURE__*` variable, do not list the environment, and do not open the file that holds them. If the user pastes a secret, do not repeat it or write it to a file: say that it should be changed, and go on with the steps of [connections.md](references/connections.md).
2. **Ask before a run that writes outside the local home.** The local home is `.debussy/local` in the project. An ingestion with `--local` writes only there, so run it freely. Ask first, and name what will be written, for: a run without `--local`; every reverse ETL, since it writes to its destination; synthetic data, which goes to a database that must hold nothing else; and `debussy env create`, which creates buckets and schemas. One yes covers that command, not the later ones.
3. **Ask before you overwrite or delete.** `--force` replaces files the user may have edited. So does deleting the local warehouse.
4. **Ask only what changes the result**, in one message when you can, and propose an answer. The steps below say what.

## Reading a result

`debussy validate`, `debussy schema check` and `debussy env check` take `--json`. The object on the standard output has `ok`, and warnings go to the standard error.

- Exit code 0: it worked, `ok` is `true`.
- Exit code 1: it ran and found a problem, `ok` is `false`, and the object says where. For `debussy run`, a task failed.
- Exit code 2: it could not run, and there is no JSON. The line `debussy: error: ...` on the standard error says why.

[troubleshooting.md](references/troubleshooting.md) has the errors, what they mean and the fix.

## Steps for an ingestion

A reverse ETL has the same steps with another command in step 4: read [reverse-etl.md](references/reverse-etl.md).

If the user has no source, or wants data for a demo, a workshop or a test, do steps 1 to 3 and read [synthetic-data.md](references/synthetic-data.md): it interviews the user, fills a database and ingests it.

If the user wants an answer, a report or a metric from tables that are already ingested, read [transformations.md](references/transformations.md).

### 1. Install

Check with `debussy --version` and `debussy new pipeline --help`. This skill needs 2.0.0rc3 or later; an older one has no `debussy new`. Install in the project's virtual environment, with Python 3.11.5 or later and the extras for the source and the warehouse:

```bash
python -m venv .venv
.venv/bin/pip install --upgrade "debussy[nocloud,mysql]"
```

`nocloud` is DuckDB and local folders. [connections.md](references/connections.md) lists the extras of each database and cloud.

### 2. The project

Look for an `environment.yaml` in this folder or a parent. If there is one, it is the project: use it, and do not create another.

Otherwise ask for the folder's name and where the data should go. Propose no cloud (local folders and DuckDB), which needs no account and can move to a cloud later with another environment file:

```bash
debussy new project shop --set platform=none --no-input
cd shop
```

For a cloud, `--set platform=gcp`, `aws` or `azure`. Ask for the values instead of guessing, and give each with `--set KEY=VALUE`: `project` and `region` for `gcp`; `bucket` and `region` for `aws`; `account`, `container` and `region` for `azure`; and `warehouse`. An unknown key fails with the list of the keys. Add `--set airflow=yes` when the pipelines will run on Airflow.

### 3. The connection

Agree on a short id for the source, such as `shop_db`, and have the user store the connection, as [connections.md](references/connections.md) says. A SQLite file has no secret, so set that one yourself.

### 4. The pipeline

Ask for the tables, how often it runs (default: once a day) and the first date to load. Then:

```bash
debussy new pipeline shop_orders --type rdbms_ingestion --source shop_db --tables customers,orders --schedule @daily --start-date 2026-01-01 --no-input
```

Without `--tables` it takes every table. If the user does not know the names, run it so, show the movements it wrote and agree on the ones to keep. Then run it again with `--tables` and `--force`.

It writes `pipelines/shop_orders/composition.yaml`, with a movement per table, and a table definition for each in `table_schemas/`. Read them and settle these with the user:

- **How each table is loaded.** A table with a timestamp is loaded incrementally: the `WHERE` of its `extraction_query` takes the rows whose `updated_at` (or the best timestamp it found) is in the run's window. Say which column was picked, and ask if it changes whenever a row does. `created_at` misses updates. For another column, change it in both lines of the `WHERE`. For a full load, remove the `WHERE` and change `_load_flag=incr` to `_load_flag=full` in `storage_partition_schema`.
- **Each `# TODO` in a table definition.** The source's type needs a choice, such as a `numeric` without a precision. Ask what the column holds, and write the type (`DECIMAL(12, 2)`) in place of `VARCHAR`, without the comment. Do it before the first run: a table that exists keeps the types of its columns.
- **Personal data.** Point out columns such as an email, a phone or a document number, and ask if they should be loaded. To leave one out, remove it from the query and from the table definition, and name it in a comment of the query, so that `schema check` does not report it: `-- left out: email, phone`.

### 5. Check

```bash
debussy schema check pipelines/shop_orders/composition.yaml --json
debussy validate pipelines/shop_orders/composition.yaml --json
debussy plan pipelines/shop_orders/composition.yaml --format tree
```

`schema check` compares the table definitions with the source, so it also proves that the connection works. `validate` checks that every task can run here; it does not open the connection. Fix what they find before you run.

With a cloud, also run `debussy env check --json`. For what is `missing`, propose `debussy env create`: show the list, and add `--yes` only after the user agrees. With no cloud, `missing` is normal before the first run, which creates the folders and schemas.

### 6. Run

Pick a day with data: ask the user, or take the first date.

```bash
debussy run pipelines/shop_orders/composition.yaml --logical-date 2026-01-01 --data-interval-end 2026-01-02 --local --quiet
```

- **Always give `--data-interval-end`.** Without it the window is empty: the run succeeds, loads no row, and replaces that date's rows with none.
- One run loads one window. For more days, run once per day, in order.
- Running a date again replaces its rows, so a rerun is safe.
- `--local` keeps the storage and the warehouse in the local home, in any project. Without it, the run uses the environment's own buckets and warehouse: ask first (rule 2).

If a task fails, read the error, fix the cause and continue the same run from its summary, whose path is in the last line:

```bash
debussy run pipelines/shop_orders/composition.yaml --local --resume .debussy/local/runs/shop_orders/<run id>.json
```

### 7. Look at the data

A run that succeeds may still have loaded nothing. Count the rows. With DuckDB, a table is `<raw dataset>.<source type>_<source name>_<movement>`, from `source` in the pipeline and `raw_dataset` in the environment (`debussy_raw` by default):

```bash
python -c "import duckdb; duckdb.connect('.debussy/local/data/warehouse.duckdb', read_only=True).sql('SELECT _ts_window_start, count(*) FROM debussy_raw.mysql_shop_orders GROUP BY 1 ORDER BY 1').show()"
```

Tell the user what was loaded: the tables, the rows and the dates. Say what they can do next, in one line: load more dates, turn the tables into metrics ([transformations.md](references/transformations.md)), send data back (reverse ETL), run it on Airflow or move it to a cloud.

## A project that exists

- **The source changed.** `debussy schema check <pipeline> --json` lists it: `differences` for a column that is `missing` in the definition, `retyped` or `extra`, and `new_columns` for one the query does not read. Agree with the user, change the query and the definition, and check again. The next run adds a new column to the table. `debussy schema generate <pipeline> --movement orders --force` writes the whole definition again instead, without the types chosen for a `# TODO`. With `--strict`, a new column fails too: propose it for CI.
- **A pipeline from Debussy 1.x** (`dag_parameters`, `debussy_concert`): `debussy migrate <folder> --diff` shows the changes and writes nothing. Show them, then add `--write`.
- **SQL transformations** (`sql_transformation`): see [transformations.md](references/transformations.md).
- **dbt models**: `dbt_transformation` pipelines run a dbt project. `debussy new` does not write them yet; start from the [example](https://github.com/debussy-labs/debussy/tree/main/examples/data_transformation/duckdb_sakila_transformation).
- **Airflow**: `debussy new project` with `--set airflow=yes` writes `dags/debussy_dags.py`, which builds a DAG per pipeline. On Airflow, a connection id is an Airflow connection, not a variable. See [Deploying to Airflow](https://github.com/debussy-labs/debussy/wiki/User's-Guide#deploying-to-airflow).

`debussy <command> --help` has every option, and the [local runs guide](https://github.com/debussy-labs/debussy/blob/main/docs/local.md) the rest.
