# Project and pipeline scaffolding

Spec of [ADR-0038](../adr/0038-the-cli-scaffolds-projects-and-pipelines-from-the-source.md) (Proposed). When it ships, this content moves to `docs/local.md` ("Commands", "The local home"), `docs/quickstart.md` (step 2) and `docs/contract.md` ("The debussy command").

## The flow

```bash
pip install "debussy[mysql]"        # the extra of the source database
debussy new project shop            # asks the environment questions, writes ./shop
cd shop
export DEBUSSY__CONNECTION__SHOP_DB='{"type": "mysql", "host": "...", "user": "...", "password": "..."}'
debussy new pipeline shop_orders    # asks the connection and tables, writes pipelines/shop_orders/
debussy validate pipelines/shop_orders/composition.yaml
debussy run pipelines/shop_orders/composition.yaml
```

## `debussy new project [folder]`

- The folder: the one given; else it asks for the project name and offers `./<name>` (Enter accepts it). `.` takes the current directory if it is empty, else only with `--force`. With `--no-input` the folder is required.
- It asks the `debussy init` questions (platform, warehouse, layers, engines), with the same `--set KEY=VALUE` and `--no-input` options.
- It writes:

  ```
  <folder>/
  ├── environment.yaml       # as debussy init writes it
  ├── pipelines/
  ├── dags/debussy_dags.py   # only when Airflow is chosen: calls load_dags
  ├── .gitignore             # .debussy/
  └── README.md              # the next commands
  ```

- It does not create `.debussy/`: the first run does.
- `debussy init` keeps writing the environment file alone.

## `debussy new pipeline <id>`

- Runs anywhere inside a project; writes `pipelines/<id>/` in the project root. An existing folder is refused unless `--force`.
- `--type`: `rdbms_ingestion` (the default), `reverse_etl_warehouse_to_rdbms` or `reverse_etl_warehouse_to_storage`; else it asks. `dbt_transformation` and `warehouse_ingestion` ([ADR-0039](../adr/0039-warehouse-ingestion-replaces-bigquery-ingestion.md)) fail with a message: they come in 2.1, and `warehouse_ingestion` then gets the same introspection as `rdbms_ingestion`.
- `--schedule` (default `@daily`) and `--start-date` (default today) fill the `pipeline` section of every type.

### `rdbms_ingestion`

- The source: `--source <connection>` or a question. It prints how to set `DEBUSSY__CONNECTION__<NAME>` when the variable is missing, and never writes a secret. A missing driver names the extra to install.
- The tables: `--tables a,b` or `--schema s`; else it lists the source's tables and asks which to ingest.
- For each table: incremental or full. Incremental offers the first timestamp column among `updated_at`, `last_update`, `modified_at`, `last_modified`, `created_at`, else the first timestamp column; full when there is none.
- `--no-input`: every table, the defaults.
- It writes `composition.yaml`, one movement per table:
  - `extraction_query`: the table's columns, with `WHERE <column> >= {window start} AND <column> < {window end}` when incremental;
  - `data_partitioning`: `_load_flag=incr` or `full`, `_ts_window_start`, `_ts_window_end`, `_ts_logical`, `_ts_ingestion`, and a `DAY` destination partition, as the examples do;
  - `raw_table_definition: ${DEBUSSY__PIPELINE_FOLDER}/table_schemas/<table>.yaml`;
- then the table definitions, as `debussy schema generate` writes them, and prints the `validate` and `run` commands.

### `reverse_etl_warehouse_to_rdbms` and `reverse_etl_warehouse_to_storage`

No introspection and no table definition: the pipeline is written from a template, one movement per query, and the user edits the query afterwards.

- For each movement (`--movement NAME`, repeatable, or questions): its name and the warehouse query, given as `--query`, `--query-file` or the table to send (`--table`, giving `SELECT * FROM <table>`).
- `reverse_etl_query` wraps that query with `execution_date` (the run's logical date) and `load_ts`; `reverse_etl_dataset_partition_type: DAY` on `execution_date`; and `extraction_query_from_temp` reads back the run's rows, keeping the latest `load_ts`, so the pipeline is idempotent per run date ([ADR-0022](../adr/0022-backend-neutral-reverse-etl-idempotent-per-run-date.md)). Both are written in the SQL of the environment's warehouse (BigQuery, DuckDB or Actian), as the examples in `examples/reverse_etl/` do.
- `reverse_etl_warehouse_to_rdbms`: the destination database (a database of the registry, [ADR-0045](../adr/0045-each-database-has-one-entry-in-a-registry.md)), its table (`schema.table`) and connection name, with the same help to set `DEBUSSY__CONNECTION__<NAME>`; `output_config.format: PARQUET`.
- `reverse_etl_warehouse_to_storage`: the destination type (the storages the providers declare), its URI, the file format (`CSV`, with its delimiter, or `PARQUET`) and the connection.
- It prints the `validate` and `run` commands, and that the query is a placeholder to review.

## `debussy schema generate | check`

- `debussy schema generate <pipeline.yaml> [--movement NAME] [--force]` writes each movement's table definition at its `raw_table_definition` path, or at `table_schemas/<movement>.yaml` next to the pipeline when it has none, printing the key to add. An existing file is kept unless `--force`.
- `debussy schema check <pipeline.yaml> [--movement NAME]` compares each table definition with the source. Exit codes: 0 when they match, 1 on a difference (a missing, extra or retyped column, listed per movement), 2 when the pipeline or the source cannot be read.
- Only `rdbms_ingestion`: the other types have no table definitions and fail with a message.

How a definition is generated:

1. Render the movement's `extraction_query` for the pipeline's first data interval.
2. Describe its result columns without reading rows, over the source's read-only connection: name, native type, nullability and, when the column comes straight from a table, its comment.
3. Map each native type to ISO with the database's map ([ADR-0045](../adr/0045-each-database-has-one-entry-in-a-registry.md)). A type with no mapping is written as `VARCHAR` with a `# TODO` comment and a warning.
4. Write `type_system: iso`; the source columns (`REQUIRED` when not nullable, the comment as `description`); then the partition keys of `storage_partition_schema` and `_hash_key`, with their standard descriptions; and `partitioning: {type: time, granularity: DAY, field: _ts_window_start}`.

The registry entry of each database gains `tables(connection, schema)` and `describe(connection, query)`, which returns `NativeColumn` objects for its `iso_type`.

## The project root and the local home

- The project root is the folder of the environment file Debussy finds: `DEBUSSY_ENVIRONMENT_FILE`, else the nearest `environment.yaml` in the current folder or a parent.
- The local home becomes `<project root>/.debussy/local`, created on first use. `DEBUSSY__LOCAL__HOME` still moves it; outside a project it stays `.debussy/local` in the current directory.
