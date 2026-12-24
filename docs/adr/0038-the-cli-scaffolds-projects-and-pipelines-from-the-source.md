# ADR-0038: The CLI scaffolds projects and pipelines from the source

- **Status**: Accepted
- **Date**: 2026-12-17

**Context.** `debussy init` writes only the environment file. The rest of a project is written by hand from the examples: folders, the Airflow DAGs file, each pipeline YAML and one table definition per movement, with the source's columns translated to the warehouse's types. It is slow, error-prone, and drifts when the source changes. The local home (`.debussy/local`) follows the current directory, so runs from another folder scatter it.

**Decision.** `debussy new project` creates a project folder with its environment file. `debussy new pipeline` writes a pipeline in it: for `rdbms_ingestion`, it reads the source through its read-only connection, asks which tables to ingest and how, and writes the pipeline and its table definitions; for `reverse_etl_warehouse_to_rdbms` and `reverse_etl_warehouse_to_storage`, which have no table definitions, it asks for the query and the destination and writes the pipeline from a template. `debussy schema generate` and `debussy schema check` keep the table definitions of `rdbms_ingestion` in step with the source. Generated types are ISO ([ADR-0036](0036-column-types-follow-iso-sql.md)), read through the database registry ([ADR-0037](0037-a-database-registry-in-2-0.md)). No command writes a secret or overwrites a file without `--force`. The local home moves to the project root, the folder of the environment file. The commands are described in [docs/local.md](../local.md#a-new-project-and-its-pipelines).

**Consequences.** A new user goes from `pip install` to a project that runs locally in a few commands, and `schema check` catches source drift in CI. Generated files are a starting point the user reviews and owns. `debussy init` is unchanged. `dbt_transformation` follows in 2.1 with the transformation engines of [ADR-0028](0028-dbt-stays-1-x-and-airflow-only-in-2-0-transformation-engines-in-2-1.md), and `warehouse_ingestion` with [ADR-0039](0039-warehouse-ingestion-replaces-bigquery-ingestion.md); `synthetic_to_rdbms` when it ships.

**References.** [#204](https://github.com/debussy-labs/debussy/pull/204), [#155](https://github.com/debussy-labs/debussy/issues/155), [docs/local.md](../local.md).
