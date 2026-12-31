# Examples

Ready-to-use pipelines for every pipeline type. Each one is a folder with its composition YAML (and its table schemas or SQL); copy one and change the source, the query and the names to start your own.

**New here? Start with the no-cloud examples.** They run on your laptop with `pip install -e ".[nocloud]"`, SQLite as the source and DuckDB as the warehouse: see the [quickstart](../docs/quickstart.md).

## Run with no cloud

| Example | What it does | Engine | Needs |
| --- | --- | --- | --- |
| [`sqlite_sakila_ingestion`](data_ingestion/sqlite_sakila_ingestion) | Ingests a SQLite table into the raw vault and a DuckDB raw table; `composition_split.yaml` ingests two tables as one DAG each | pandas; Spark in `composition_spark.yaml` | `nocloud` (`spark` and Java 17 or 21 for Spark) |
| [`duckdb_to_sqlite`](reverse_etl/duckdb_to_sqlite) | Reverse ETL: the films per actor, from DuckDB back to SQLite (run the ingestion first) | pandas | `nocloud` |
| [`duckdb_to_sqlite_spark`](reverse_etl/duckdb_to_sqlite_spark) | The same, loaded with Spark into a staging table and merged in one transaction | Spark | `nocloud`, `spark`, Java |
| [`sqlite_retail_generation`](data_generation/sqlite_retail_generation) | Synthetic data: the related tables of a small shop, with new rows and changes every day, in SQLite, MySQL, PostgreSQL or SQL Server | synthetic | `nocloud`, `synthetic` |
| [`sqlite_orders_generation`](data_generation/sqlite_orders_generation) | Synthetic data whose rows and values follow from one another: listed rows, rows for each parent, growth, and Python functions | synthetic | `nocloud`, `synthetic` |
| [`sqlite_retail_ingestion`](data_ingestion/sqlite_retail_ingestion) | Ingests the tables of that shop: a full load on the first day, then what changed | pandas | `nocloud` |
| [`retail_star_schema`](data_transformation/retail_star_schema) | A star schema declared in YAML, with no SQL and no dbt, from the raw tables of that shop (run the ingestion first) | the warehouse | `nocloud`, `synthetic` |
| [`retail_monthly_sales`](data_transformation/retail_monthly_sales) | SQL transformation, without dbt: the sales by month, from that star schema (run it first) | the warehouse | `nocloud`, `synthetic` |
| [`ingres_sakila_ingestion`](data_ingestion/ingres_sakila_ingestion) | Ingests an Ingres table (also Actian X, Vector, the Actian Data Platform) | pandas; Spark in `composition_spark.yaml` | `nocloud`, `actian` or `actian-jdbc`, an Ingres database (Docker works) |

CI runs the SQLite and DuckDB examples on every change, locally and on Airflow.

## A whole project

[`sakila_company`](sakila_company) is a data platform in one folder: nine pipelines that fill three databases (MySQL, PostgreSQL and SQL Server) with synthetic data, ingest them, reconcile them in a data vault, build a star schema from it, and write a summary of each customer back to the CRM. It needs no cloud: the warehouse is DuckDB, and the databases are yours or come with Docker. Extras: `nocloud`, `synthetic`, `mysql`, `postgresql` and `mssql`.

## Google Cloud (BigQuery)

They read the project and the buckets from [`environment.yaml`](environment.yaml): write yours with `debussy init`. They run locally with the `gcp` extra and on Airflow with `airflow-gcp`.

| Example | What it does | Engine |
| --- | --- | --- |
| [`bigquery_ingestion_full`](data_ingestion/bigquery_ingestion_full) | A BigQuery query to a raw table, full load: one fixed partition, always overwritten | BigQuery |
| [`bigquery_ingestion_incr`](data_ingestion/bigquery_ingestion_incr) | The same, incremental: each run overwrites its logical date's partition | BigQuery |
| [`bigquery_ingestion_policy_tags`](data_ingestion/bigquery_ingestion_policy_tags) | A raw table with BigQuery policy tags on its columns | BigQuery |
| [`mysql_sakila_ingestion`](data_ingestion/mysql_sakila_ingestion) | The stores of sakila, MySQL to BigQuery, in three windows: daily, hourly and every 15 minutes | Spark on Dataproc |
| [`mysql_sakila_ingestion_yamless.py`](data_ingestion/mysql_sakila_ingestion/mysql_sakila_ingestion_yamless.py) | The same pipeline built in Python instead of YAML (needs `airflow`) | Spark on Dataproc |
| [`mysql_sakila_ingestion_serverless`](data_ingestion/mysql_sakila_ingestion_serverless) | The same database to BigQuery on Dataproc Serverless | Spark on Dataproc Serverless |
| [`postgresql_sakila_ingestion`](data_ingestion/postgresql_sakila_ingestion) | The film catalog of sakila, PostgreSQL to BigQuery | Spark on Dataproc |
| [`mssql_sakila_ingestion`](data_ingestion/mssql_sakila_ingestion) | The customers and the payments of sakila, SQL Server to BigQuery | Spark on Dataproc |
| [`sakila_transformation`](data_transformation/sakila_transformation) | A dbt project that builds `denormalized_city` from the MySQL raw tables in BigQuery (`dbt` extra) | dbt |
| [`duckdb_sakila_transformation`](data_transformation/duckdb_sakila_transformation) | dbt-duckdb builds the films per actor from the SQLite raw tables, with no cloud (`dbt-duckdb` extra) | dbt |
| [`bigquery_to_sqlite`](reverse_etl/bigquery_to_sqlite) | Reverse ETL: the films per actor from BigQuery to SQLite | pandas; Spark in [`bigquery_to_sqlite_spark`](reverse_etl/bigquery_to_sqlite_spark) |
| [`bigquery_to_mysql`](reverse_etl/bigquery_to_mysql) | Reverse ETL from BigQuery to a MySQL table | pandas |
| [`bigquery_to_storage`](reverse_etl/bigquery_to_storage) | Reverse ETL from BigQuery to a file in a Cloud Storage bucket | (file copy) |

The database ingestions read their connection from Secret Manager (`source.connection`), and their Spark job runs on the environment's runner: set `engines.spark.runner: local` to run them on your machine instead of Dataproc.

## Actian warehouse

They use [`environment_actian.yaml`](environment_actian.yaml): the Actian Data Platform Warehouse (or the Actian Analytics Engine), with the buckets on Google Cloud, AWS or Azure.

| Example | What it does | Engine |
| --- | --- | --- |
| [`actian_to_sqlite`](reverse_etl/actian_to_sqlite) | Reverse ETL: the films per actor from Actian to SQLite | pandas |
| [`actian_to_sqlite_spark`](reverse_etl/actian_to_sqlite_spark) | The same, loaded with Spark | Spark (local) |

The database ingestions (SQLite, MySQL, PostgreSQL, SQL Server, Ingres) load Actian too: run them with `--env examples/environment_actian.yaml`.

## Running them

```bash
debussy plan     <composition.yaml> --format tree   # what it will do
debussy validate <composition.yaml>                 # can it run here?
debussy run      <composition.yaml> --local --logical-date 2006-02-15 --data-interval-end 2006-02-16
```

Without `--env`, the `debussy` command uses the nearest `environment.yaml`, here [`examples/environment.yaml`](environment.yaml); `--local` swaps the cloud's storage and warehouse for local folders and DuckDB; the source still has to be reachable, so the BigQuery ingestions need BigQuery. On Airflow, [`dags.py`](dags.py) builds one DAG per example YAML. The [User's Guide](https://github.com/debussy-labs/debussy/wiki/User's-Guide#composition-definition) explains every key.
