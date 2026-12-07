# Changelog

All notable changes to Debussy are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [semantic versioning](https://semver.org/). Each change is described in detail in its pull request and in the [GitHub Releases](https://github.com/debussy-labs/debussy/releases).

## [Unreleased] - 2.0.0

Pre-releases: 2.0.0.dev1 (2026-11-27), 2.0.0.dev2 (2026-11-28), 2.0.0rc1 (local orchestrator and `debussy` command).

### Breaking changes

Each item has its migration step. The [migration guide](https://github.com/debussy-labs/debussy/blob/main/docs/migration.md) walks through them with examples.

- **The package is renamed from `debussy_concert` to `debussy`.** Install `debussy` and replace `debussy_concert` with `debussy` in your imports.
- **Environment variables use the prefix `DEBUSSY__`, not `DEBUSSY_CONCERT__`.** Rename them in your YAML files, for example `${DEBUSSY__DAGS_FOLDER}`.
- **Python 3.11+ and Airflow 3.4+ are required.** Upgrade your Airflow environment (on Cloud Composer, Composer 3 with Airflow 3).
- **Airflow, Google Cloud, dbt, MySQL and SFTP dependencies are extras.** Install the ones you use, for example `pip install "debussy[airflow-gcp,dbt]"`: `airflow-gcp` is Airflow with the Google provider, and `gcp` alone is the Google Cloud client libraries for local runs.
- **`debussy-airflow` and `airflow-dbt` are no longer dependencies.** Their operators and hooks are in `debussy.orchestrator.airflow`. Uninstall them unless other code needs them.
- **`airflow_easy_setup` and the per-pipeline DAG files are removed.** Add one DAGs-folder file that calls `debussy.orchestrator.airflow.load_dags`, and move `composition_type` and `os_env_prefix` into each composition YAML.
- **`dag_parameters.schedule_interval` is now `schedule`.** Rename the key in your YAML files and `ConfigDagParameters` calls.
- **Templates use Airflow 3 names.** Replace `execution_date` with `logical_date` and `next_execution_date` with `data_interval_end`, and `macros.ds_format(logical_date, ...)` with `logical_date.strftime(...)`.
- **Airflow code moved to `debussy.orchestrator.airflow`.** Import `AirflowService` from `debussy.orchestrator.airflow.service` instead of `debussy_concert.core.service.workflow.airflow`.
- **Some internal modules moved.** If your code imports them, import `StartMotif` and `EndMotif` from `debussy.core.motif.lifecycle`, the BigQuery job builders (`TableReference`, `BigQueryTimePartitioning`, `BigQueryJobMixin`) from `debussy.provider.gcp.bigquery.jobs`, and `BigQueryQueryJobMotif` from `debussy.pipeline.reverse_etl.motif.bigquery_query_job`.
- **`debussy.backends` from the 2.0.0.dev pre-releases is now `debussy.orchestrator`.** Replace `debussy.backends.airflow` (for example in `from debussy.backends.airflow import load_dags`) with `debussy.orchestrator.airflow`.
- **The Airflow `DummyMotif` is removed.** It had no users; use an `EndMotif` or a motif of your own.
- **Reverse ETL to a database on Airflow uses the destination's Airflow provider.** `StorageToRdbmsOperator` writes with the hook of the connection's type (`MySqlHook` from `apache-airflow-providers-mysql`, `PostgresHook`...), so install `debussy[airflow-mysql]` (or `airflow-postgresql`); without the provider it logs a warning and writes with SQLAlchemy and `debussy[mysql]`'s PyMySQL. The `mysql` extra no longer installs `mysqlclient`. `MySqlConnectorHook` and `DbApiHookInterface` are removed; `destination_connection_id` and the YAML do not change.
- **The reverse ETL to a database is the composition type `reverse_etl_bigquery_to_rdbms`, and `destination_type` names the database.** It writes to MySQL, PostgreSQL, SQLite and SQL Server. In your YAML files, replace `composition_type: reverse_etl_bigquery_to_mysql` with `reverse_etl_bigquery_to_rdbms`, and `destination_type: rdbms` with `mysql`; both old values fail with a message naming the new one.
- **The environment sets its warehouse.** Add `warehouse: bigquery` to your environment YAML (or `ConfigEnvironment(warehouse="bigquery")`). Without it, an Airflow DAG fails to build with a message listing the warehouses, and a local run uses DuckDB (`.debussy/local/warehouse.duckdb`, and `.debussy/local/storage` as the storage root unless one is set) with a warning.
- **"Lakehouse" names are now "warehouse".** In the environment YAML, rename `data_lakehouse_connection_id` to `warehouse_connection_id` (variable `DEBUSSY__WAREHOUSE_CONNECTION_ID`); the old key fails with a message naming the new one. The dbt pipelines' `DataLakehouseTransformationPhrase` is `WarehouseTransformationPhrase`, so their Airflow task ids change (`TransformationMovement.WarehouseTransformationPhrase.dbt_run`) and earlier runs show under the old ids. The table entity is neutral: `BigQueryTable`, `BigQueryTableSchema`, `BigQueryTableField`, `BigQueryPolicyTags` and `BigQueryTimePartitioning` (`debussy.core.entities.table`) are `Table`, `TableSchema`, `Column`, `PolicyTags` and `TimePartitioning`, with `columns()` and `partitioning_dict()` for the warehouse actions. `GoogleCloudLakeHouseService` and the unused `TablesService` are removed.
- **Reverse ETL to storage uses the providers' transfer operators.** `GCSToGCSOperator`, `GCSToSFTPOperator` and `GCSToLocalFilesystemOperator` replace the ported `StorageToStorageOperator`, and the storage hooks ported from debussy_airflow (`debussy.orchestrator.airflow.hooks`) are removed. `StorageToStorageOperator` is now a generic copy on the providers' hooks, with plain params (URIs, storage types, connection ids). For SFTP, install `debussy[airflow-sftp]` and rename the connection's extras to the Airflow SSH names: `ignore_hostkey_verification` is `no_host_key_check` and `private_key_pass` is `private_key_passphrase`. A `gcs` destination is copied with the credentials of `destination_connection_id`, which must also read the exported file.

### Added

- **Warehouse actions that name no warehouse.** Motifs describe tables, loads, queries and extracts as `warehouse.create_table`, `warehouse.update_table`, `warehouse.load`, `warehouse.query` and `warehouse.extract`, with neutral params (`debussy.core.warehouse`), instead of BigQuery job configurations. The environment's `warehouse` (`bigquery` or `duckdb`) picks the implementation: BigQuery (`debussy.provider.gcp.bigquery.warehouse`, the same operators and requests as before) or DuckDB (`debussy.provider.nocloud.duckdb.warehouse`, DuckDB SQL: tables, external tables as views, Parquet loads, queries, and extracts with `COPY ... TO`). On Airflow, DuckDB actions run in the task with `DebussyActionOperator`. The core keeps only the contract: each provider declares the warehouses it implements (`WAREHOUSES`, and `AIRFLOW_WAREHOUSES` for its operators), collected by `debussy.provider.warehouses`, so a new warehouse (Redshift, Snowflake, Actian...) needs no change to the core or the orchestrators. The motifs take `write_mode` (`append`, `truncate`, `empty`) and `create_mode` (`if_needed`, `never`) instead of BigQuery's `write_disposition` and `create_disposition`; each warehouse translates them (BigQuery's `WRITE_TRUNCATE`... are refused with the valid modes). Each provider package declares in its `__init__` what it offers (`WAREHOUSES`, `LOCAL_ACTIONS`, `AIRFLOW`), listed once in `debussy.provider.PROVIDER_PACKAGES`; both orchestrators read these declarations and import no provider package.
- **Cloud actions on Airflow without the provider.** When the provider operator of a cloud action cannot be imported (for example `debussy[airflow,gcp]` without `apache-airflow-providers-google`), the DAG gets `DebussyActionOperator`, which runs the action's local function inside the task with the credentials of the task's Airflow connection (with the Google provider's hook, or from the connection's `key_path`, `keyfile_dict` and `project` extras without it), and Debussy logs a warning naming the package. `DEBUSSY__AIRFLOW__USE_PROVIDER_OPERATORS=false` forces it. The provider operators stay the default: the fallback has no deferrable mode, job links, job cancellation on kill or OpenLineage. Debussy's own operators read and write `gs://` files with Debussy's storage functions when the Google provider is missing.
- `debussy.orchestrator.airflow.load_dags`, one loader for YAML pipelines (`composition_type` and `os_env_prefix` keys) and pipelines built in Python. It logs and skips a pipeline that fails to build; `strict=True` raises.
- An orchestrator-neutral task contract in `debussy.core.tasks`: `TaskSpec` (with `always_run` and `result_of()`), `RunContext`, `Capability`, `ActionRegistry`. A motif can define `tasks()` instead of overriding `build()`, and the Airflow orchestrator builds those tasks as operators (`debussy.orchestrator.airflow.tasks`).
- Characterization tests that compare every example DAG with a committed snapshot, and CI on GitHub Actions.
- A release workflow that publishes to PyPI with Trusted Publishing and creates a GitHub Release.
- Jinja2 as a core dependency.
- A guide to local runs, [docs/local.md](https://github.com/debussy-labs/debussy/blob/main/docs/local.md).
- `pandas` and `pyarrow` as core dependencies. The `gcp` extra is the Google Cloud client libraries (`google-cloud-bigquery`, `google-cloud-storage`, `google-cloud-dataproc`), so GCP pipelines can run locally without Airflow, and the new `airflow-gcp` extra adds Airflow and its Google provider. The base install has no cloud SDK, so other clouds can be added as extras of their own. `mysql` no longer lists `pandas`.
- `debussy.core.pipelines`, which finds, loads and builds pipelines for any orchestrator (`find_yaml_pipelines`, `load_yaml_pipeline`, `build_workflow`). `load_dags` is built on it.
- `debussy.orchestrator.local`, an orchestrator that builds a pipeline as a plain graph (`LocalWorkflowService`, `Plan`) with the same task ids and edges as Airflow, and `validate_plan`, which reports the tasks it cannot run locally (missing named actions or capabilities).
- `debussy.orchestrator.local.run_plan`, which runs a plan in-process: tasks in topological order, templated params rendered with the `RunContext`, results passed on (`ti.xcom_pull` by task id, `task_result` by name within the motif), retries, stop at the first failure (`always_run` tasks still run), structured logs on the `debussy.run` logger and a JSON run summary (`RunResult.write`).
- The `debussy` command (also `python -m debussy`): `validate`, `plan [--json]` and `run [--logical-date] [--data-interval-start/end] [--param KEY=VALUE] [--summary FILE]` for a pipeline YAML file or a Python pipeline (`file.py:name` or `module:name`). It runs pipelines with the local orchestrator, without Airflow, and writes the run summary to `.debussy/runs/<pipeline>/<run id>.json`.
- Partial reprocessing with the local orchestrator ([#35](https://github.com/debussy-labs/debussy/issues/35)): `debussy run --only TASK` and `--from TASK` run a subset of the tasks (ids or patterns), and `--resume SUMMARY` continues an earlier run with its dates, `dag_run.start_date`, run id, params and results, rerunning the tasks that did not succeed. `run_plan` takes `select` and `previous`, and `RunResult.read` loads a summary.
- `{{ run_start }}` in templates: when the run started, stable across partial reprocessing ([#35](https://github.com/debussy-labs/debussy/issues/35)). On Airflow it is the `current_date` returned by the movement's `begin_dag` task, so clearing tasks of a finished run (which resets `dag_run.start_date`) still builds the first run's raw vault path; it falls back to `dag_run.start_date`. Locally it is the run start, kept by `debussy run --resume`.
- The package layout separates orchestrators, engines and providers: `debussy.orchestrator` (`airflow`, `local`), `debussy.engine` (processing engines) and `debussy.provider` (one package per cloud, starting with `debussy.provider.gcp`). The README describes what lives where.
- Implementations of the BigQuery (`bigquery.insert_job`, `create_table`, `update_table`) and Dataproc (`dataproc.create_cluster`, `submit_job`, `delete_cluster`, `create_batch`) actions with the Google Cloud client libraries (`debussy.provider.gcp`), registered by the local orchestrator, so the BigQuery and RDBMS ingestion pipelines run with `debussy run`. Credentials come from Application Default Credentials, or per connection id from `DEBUSSY__GCP__<CONN_ID>` (JSON with `project`, `key_path`, `location`). The local `debussy.begin` returns the run's dates, as on Airflow.
- RDBMS ingestion without Dataproc: `extraction_engine: pandas` runs the extraction query with SQLAlchemy and pandas in the task's own process and writes Parquet (with the same `_hash_key` column as the PySpark script) to the raw vault (the `rdbms.to_storage` action): on Airflow `RdbmsToStorageOperator`, which reads with the source's Airflow hook (`get_df`) and writes with `GCSHook`, falling back to SQLAlchemy without the provider; locally with SQLAlchemy. Both write the same file, in the format named by the action's `file_format` parameter (only `parquet` today; formats are registered in `debussy.engine.pandas.rdbms.FILE_FORMATS`). It is the default when the pipeline has no `dataproc_config`; pipelines with a `dataproc_config` keep Dataproc. The source connection comes from Secret Manager, `env:<VARIABLE>`, `file:<path>` or a connection id (`debussy.provider.connections`; on Airflow a secret becomes an Airflow connection for the duration of the task, so the providers' hooks can use it, and the reverse ETL's `StorageToRdbmsOperator` accepts secret URIs the same way), and the Parquet file goes to Cloud Storage or a local folder (`debussy.provider.storage`). Inside an Airflow task, Google Cloud credentials come from the Airflow connection `gcp_conn_id`. The engine is `debussy.engine.pandas`. SQLite sources are supported with pandas. New core dependency `SQLAlchemy`, `google-cloud-secret-manager` in the `gcp` extra, and database driver extras `mysql` (adds `PyMySQL`), `postgresql` and `mssql`.
- Runs with no cloud: `debussy run --storage-root DIR` reads and writes `gs://` URIs under a local folder, and `--warehouse FILE` runs the `bigquery.*` actions (tables and Parquet load jobs, with partition decorators) on a DuckDB file (`debussy.provider.nocloud`, settings `DEBUSSY__NOCLOUD__STORAGE_ROOT` and `DEBUSSY__NOCLOUD__WAREHOUSE`). DuckDB comes with the new `nocloud` extra. A new example, `examples/data_ingestion/sqlite_sakila_ingestion`, ingests a SQLite database with pandas, and CI runs it this way.
- Reverse ETL to a database runs locally: `storage.to_rdbms` is a named action with plain params (connection id, file URI, table). On Airflow it is `StorageToRdbmsOperator`, built on provider hooks (the Google provider's `GCSHook` and the destination connection's hook, `insert_rows(replace=True)`). Locally it is `debussy.engine.pandas.reverse_etl.storage_to_rdbms`, which reads the CSV from Cloud Storage or a local folder with pandas and upserts it by the table's primary key with SQLAlchemy (MySQL, PostgreSQL, SQLite, and SQL Server with `MERGE`). Both create the table when it does not exist. Locally the destination comes from a secret URI or `DEBUSSY__CONNECTION__<ID>` (`debussy.provider.connections`). New extras `airflow-mysql`, `airflow-postgresql` and `airflow-mssql`.
- Composition type `reverse_etl_bigquery_to_rdbms`: the movement's `destination_type` names the database, `mysql`, `postgresql`, `sqlite` or `mssql` (alias `sqlserver`). New example `examples/reverse_etl/bigquery_to_sqlite`. The composition class is now `BigQueryToRdbms` in `debussy.pipeline.reverse_etl.composition.bigquery_to_rdbms` (was `BigQueryToMysql` in `bigquery_to_mysql`).
- Reverse ETL to storage runs locally: `storage.to_storage` is a named action with plain params (`debussy.provider.storage.copy_file`), copying to Cloud Storage, an SFTP server (`debussy.provider.sftp`, paramiko) or a local path. New destination types `local`, and, on Airflow, `s3` (`GCSToS3Operator`), `azure_blob` (`GCSToAzureBlobStorageOperator`) and `adls` (`StorageToStorageOperator`, which copies between any two of Cloud Storage, S3, Azure Blob Storage, Azure Data Lake Storage Gen2, SFTP and a local path with the providers' hooks). New extras `airflow-sftp`, `airflow-aws` and `airflow-azure`.
- Reverse ETL exports to Parquet: `output_config` accepts `format: PARQUET` (with `compression`, `SNAPPY` by default), and `storage.to_rdbms` loads Parquet as well as CSV. Parquet keeps the column types and tells NULL from empty text, which a BigQuery CSV export cannot, so the reverse ETL to database examples now use it. CSV stays supported.

### Changed

- **Code grouped by cloud.** Everything about Google Cloud is in `debussy.provider.gcp`: the local functions (client libraries only) and `debussy.provider.gcp.airflow`, its Airflow side and the only module of the package that imports Airflow: the operator subclasses (`BigQueryInsertJobOperator`, `DebussyDataprocDeleteClusterOperator`, `DataprocServerlessSubmitJobOperator`, moved from `debussy.orchestrator.airflow.bigquery_job` and `.dataproc`), the GCP action table, the `storage.to_storage` transfer operators and the `GCSHook` storage functions. Its docstring explains why it is a module of its own. The S3, Azure and SFTP hooks of Debussy's own operators moved the same way, to `debussy.provider.aws.airflow`, `debussy.provider.azure.airflow` and `debussy.provider.sftp.airflow`. `debussy.orchestrator.airflow` holds no cloud code: it collects each provider's actions and storages, and picks a file's hook by its URI scheme (`debussy.orchestrator.airflow.storages`). `debussy.core.service.lakehouse.bigquery_job` is now `debussy.provider.gcp.bigquery.jobs`. `debussy.core.service.lakehouse.google_cloud` (`GoogleCloudLakeHouseService`) is removed (see Breaking changes).
- The BigQuery motifs emit the `warehouse.*` actions instead of `bigquery.insert_job`, `bigquery.create_table` and `bigquery.update_table`, and the Airflow DAGs are unchanged. The `bigquery.*` actions stay, for motifs of your own, and always run on BigQuery: the DuckDB warehouse of 2.0.0rc1, which read BigQuery job configurations, now takes the `warehouse.*` params.
- The package metadata, dependencies, extras and the pytest settings moved from `setup.cfg`, `setup.py` and `pytest.ini` to `pyproject.toml` (PEP 621), with the ruff settings. The built package is the same; its metadata now has a `License-Expression` and project URLs.
- Ruff replaces black and flake8 for linting and formatting (CI job "Lint", pre-commit). The lint rules now cover pyflakes, pycodestyle, import order, pyupgrade for Python 3.11 and bugbear, and the code was updated to pass them. `TaskState` and `Capability` are now `StrEnum`s, so their members print as their value.
- The examples build their `_ts_ingestion` / `_ingestion_ts` partitions with `run_start` instead of `dag_run.start_date`.
- Every pipeline motif (BigQuery, storage, dbt and Dataproc export) and the start and end motifs describe their work with `tasks()` and named actions. They import without Airflow.
- Only `debussy.orchestrator` and the pipeline compositions import Airflow. The core, configs, phrases and motifs import without it.
- The `bigquery_ingestion_incr` example builds its partition with `logical_date.strftime('%Y%m%d%H')`.

### Fixed

- **Empty ingestion windows on Airflow 3.** Airflow 3 turns a cron `schedule` into a `CronTriggerTimetable` by default, whose data interval is a single point in time, so `${<prefix>_WINDOW_START}`..`${<prefix>_WINDOW_END}` was empty: the extraction read no rows and the load replaced the partition with nothing, without an error. Debussy DAGs with a cron `schedule` now use `CronDataIntervalTimetable`, whatever `[scheduler] create_cron_data_intervals` says: each run covers the interval from the previous schedule time to its own, as on Airflow 2. `${<prefix>_WINDOW_START}` is now `data_interval_start` (was `logical_date`, the same value for scheduled runs), so manual runs and `airflow dags test <dag> <date>` ingest the last complete interval before `<date>`. The RDBMS ingestion examples take `destination_partition` from `data_interval_start`, the partition the window's rows belong to. The window variables also keep the time of day (`%Y-%m-%d %H:%M:%S`; they truncated to the day before, which left hourly and quarter-hour pipelines with an empty window on every run but the last of the day); daily runs at midnight render the same values. Locally nothing changes for daily windows: `data_interval_start` defaults to `--logical-date`.
- Manual runs without a logical date (the Airflow 3 default) render their templates, as if triggered at their `run_after` time.
- Parsing the DAGs no longer needs any connection: `GCSHook` connects on first use.
- Reverse ETL to a database writes values as bound parameters, so text with quotes no longer breaks the statement, and empty CSV fields (BigQuery's NULL) load as NULL instead of empty strings.
- The Dataproc tasks use the environment's `warehouse_connection_id` (then `data_lakehouse_connection_id`) instead of `google_cloud_default`.
- `CreateExternalBigQueryTableMotif` works again, with `BigQueryCreateTableOperator`.
- A `ConfigRdbmsDataIngestion` built in Python gets the default PySpark script, which fixes the Python-API ("yamless") example.
- The dbt paths of the `sakila_transformation` example.

## [1.2.0]

### Added

- `airflow_easy_setup` and Dataproc Serverless support.
- A package summary.

### Fixed

- Packaging: 1.0.0 and 1.1.0 shipped without their subpackages.
- `debussy-airflow` 0.0.7+ is required, so the package installs again.

## [1.1.0]

### Added

- Dataproc Serverless support.

### Fixed

- BigQuery load with a schema.

## [1.0.0]

### Changed

- Improved folder structure and dependencies.

## [0.1.0]

First release.

[Unreleased]: https://github.com/debussy-labs/debussy/compare/v1.2.0...HEAD
[1.2.0]: https://github.com/debussy-labs/debussy/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/debussy-labs/debussy/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/debussy-labs/debussy/releases/tag/v1.0.0
