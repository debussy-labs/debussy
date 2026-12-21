# ADR-0040: dbt 1.x runs on Airflow and in `debussy run`; dbt v2 later

- **Status**: Proposed
- **Date**: 2026-12-17
- **Supersedes**: [ADR-0028](0028-dbt-stays-1-x-and-airflow-only-in-2-0-transformation-engines-in-2-1.md)

**Context.** [ADR-0028](0028-dbt-stays-1-x-and-airflow-only-in-2-0-transformation-engines-in-2-1.md) left dbt on Airflow only, with flags that break on current dbt (`--models`, `--data`, `--schema`). A pipeline that transforms with dbt could not run with `debussy run`, and no example ran without a cloud. dbt v2 is a Rust binary under a new license, with no Actian adapter, and the Airflow integrations that run one task per model (Cosmos) target dbt 1.x.

**Decision.** 2.0 keeps dbt 1.x (1.10 and later) and runs it with both orchestrators, through the `dbt.run` action. dbt is a subprocess, never imported, so it can live in another environment (`dbt_bin`). The command is `dbt run` only, built in one place for both orchestrators: `select` chooses the models, `models` is merged into it, and `data` or `schema` make the pipeline fail to load. Debussy fills in what the profile leaves out (BigQuery credentials from the connection, the DuckDB warehouse file) in a private copy that it removes when dbt ends. Providers declare their profile fillers (`DBT_PROFILES`). DuckDB joins BigQuery, with the extra `dbt-duckdb` and an example that CI runs. No new YAML keys. dbt v2 and one task per model (Cosmos on Airflow, an equivalent elsewhere) come with the transformation engines ([#121](https://github.com/debussy-labs/debussy/issues/121)).

**Consequences.** Transformation pipelines run on a laptop like the others, and the no-cloud example covers them in CI. `dbt test` and `dbt build` do not run in the pipeline until per-model tasks exist. Actian has no dbt adapter, so dbt on Actian stays unsupported. A DuckDB warehouse takes one writer at a time: dbt fails if another program holds the file.

**References.** [#127](https://github.com/debussy-labs/debussy/pull/127), [docs/local.md, dbt transformations](../local.md#dbt-transformations), [#121](https://github.com/debussy-labs/debussy/issues/121).
