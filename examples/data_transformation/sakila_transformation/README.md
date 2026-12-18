# dbt transformation (BigQuery)

A `dbt_transformation` pipeline that builds `denormalized_city` from the raw tables
`mssql_sakila_city` and `mssql_sakila_country`, which the `mssql_sakila_ingestion`
example loads.

- It is written for BigQuery: its profile (`bigquery_warehouse`) is a BigQuery one, and
  its SQL uses BigQuery syntax (`QUALIFY`, `TIMESTAMP(...)`).
- On Airflow, install `debussy[airflow-gcp,dbt]`; the operator puts the key of the
  warehouse connection in the `service-account-json` target.
- Locally, install `debussy[gcp,dbt]` and run it with `debussy run`. The same target runs
  with the key file of the connection (`key_path` in `DEBUSSY__GCP__<CONN_ID>`), or with
  Application Default Credentials (`gcloud auth application-default login`) when it has
  none. See [dbt transformations](../../../docs/local.md#dbt-transformations).
- The tests in `schema.yaml` do not run in the pipeline: Debussy runs `dbt run` only.
  Run `dbt test` or `dbt build` in `sakila_dbt` to check them.
- For a run with no cloud, see
  [`duckdb_sakila_transformation`](../duckdb_sakila_transformation).
- dbt transformations on the Actian warehouse are not supported in 2.0: there is no dbt
  adapter for Actian.
