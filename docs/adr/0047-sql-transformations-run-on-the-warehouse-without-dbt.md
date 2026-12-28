# ADR-0047: SQL transformations run on the warehouse, without dbt

- **Status**: Proposed
- **Date**: 2026-12-23

**Context.** The only transformation Debussy ships is `dbt_transformation` ([ADR-0040](0040-dbt-1-x-runs-on-airflow-and-in-debussy-run.md)), and dbt has no adapter for Actian, so a project on the Actian warehouse ([ADR-0024](0024-actian-as-a-first-class-source-and-warehouse.md)) stops at the raw layer. An adapter for dbt 1.x would not last: that line only gets critical fixes until July 2027, and dbt v2 takes another kind of adapter. On the other warehouses, a few tables of SQL need a dbt project, a profile and an extra. Every warehouse already implements `warehouse.query`, which runs a query and writes its rows to a table ([ADR-0012](0012-a-neutral-warehouse-contract.md)); the reverse ETL uses it.

**Decision.** A new pipeline type, `sql_transformation`, joins `dbt_transformation` in the data transformation family. Each movement writes one table from one `SELECT`, given in the YAML or in a file. It emits `warehouse.query`, so the core gets no new action and every warehouse runs it, with both orchestrators ([ADR-0008](0008-motifs-emit-named-actions-orchestrators-implement-them.md)). Debussy finds the order: when the SQL of a movement names the table that another movement writes, that movement runs first, and unrelated movements may run in parallel. `depends_on` adds a dependency that the SQL does not show. A run replaces the table, or one partition of it, and never appends, so a rerun is safe. The SQL is in the warehouse's own dialect: Debussy renders its templates and does not translate it. It is a type of its own, not an `engine` of a common type, because the two are not interchangeable: a dbt movement is a project, a SQL movement is a table.

**Consequences.**
- A pipeline goes from the source to transformed tables on Actian, BigQuery and DuckDB with nothing else to install.
- The order cannot be forgotten, and `debussy plan` shows it. `debussy validate` refuses a cycle, an unknown name in `depends_on` and two movements that write the same table.
- Debussy looks for table names in the SQL, outside strings and comments; it does not parse the SQL. It misses a table read through a view: the movement needs `depends_on`. A table of the pipeline named without its schema gets a warning.
- Movements that depend on each other cannot be split into workflows, so `pipeline.split_by_movement: true` is refused when there are dependencies ([ADR-0034](0034-play-is-the-models-public-verb-one-workflow-per-movement-on-request.md)).
- Moving to another warehouse may mean rewriting the SQL.
- Data tests, views, merges and translation between dialects are left out. dbt stays the choice for larger projects. The native SQL engine ([#173](https://github.com/debussy-labs/debussy/issues/173)) builds on this type.
- The YAML keys are public once released ([docs/contract.md](../contract.md)).

**References.** [#206](https://github.com/debussy-labs/debussy/issues/206), [#173](https://github.com/debussy-labs/debussy/issues/173), [#121](https://github.com/debussy-labs/debussy/issues/121).
