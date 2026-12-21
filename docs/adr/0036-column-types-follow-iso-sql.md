# ADR-0036: Column types follow ISO SQL; BigQuery names until 3.0

- **Status**: Accepted
- **Date**: 2026-12-17
- **Supersedes**: [ADR-0033](0033-column-types-use-the-bigquery-standard-sql-names.md)

**Context.** Table definitions use BigQuery type names ([ADR-0033](0033-column-types-use-the-bigquery-standard-sql-names.md)), the last BigQuery vocabulary in the warehouse contract ([ADR-0012](0012-a-neutral-warehouse-contract.md)), whose table names already follow ISO/IEC 9075. Four modules keep private maps from those names, nothing validates them, parameterized types cannot be written, and `BIGNUMERIC` is silently cast to `DOUBLE` on DuckDB and Actian. ISO SQL (ISO/IEC 9075-2) is the vocabulary SQL users know, and no engine follows it exactly. But `TIMESTAMP`, `INTEGER`, `FLOAT` and bare `NUMERIC` mean something else in ISO than in the existing YAML, so a file's words alone cannot tell which meaning it uses.

**Decision.** Column types follow ISO/IEC 9075-2, plus `VARCHAR` and `VARBINARY` without a length. A table definition declares `type_system: iso` or `bigquery` at its root; without it, it is read as `bigquery` with a deprecation warning until 3.0, where the default becomes `iso` ([ADR-0020](0020-neutral-yaml-keys-old-keys-deprecated-until-3-0.md)). Types are parsed and validated when loaded (`debussy/core/contracts/types.py`), then each warehouse, BigQuery included, and each database ([ADR-0037](0037-a-database-registry-in-2-0.md)) maps them to its own, and maps its own back to ISO when it is read as a source ([ADR-0038](0038-the-cli-scaffolds-projects-and-pipelines-from-the-source.md), [ADR-0039](0039-warehouse-ingestion-replaces-bigquery-ingestion.md)); a type the target cannot hold exactly fails at validation. `debussy migrate` rewrites table definitions to `iso`. The types and their mappings are listed in [docs/contract.md](../contract.md#column-types).

**Consequences.** One standard vocabulary for every warehouse and database. No pipeline breaks: files without `type_system` keep their meaning and produce the same BigQuery schemas, which a characterization test checks. Typos and lossy casts are reported before a run. Two type systems coexist until 3.0, and ISO names are longer (`TIMESTAMP WITH TIME ZONE`). `policy_tags` stays a BigQuery-only column attribute.

**References.** [#153](https://github.com/debussy-labs/debussy/issues/153), [docs/contract.md, Column types](../contract.md#column-types); `GEOGRAPHY` as `GEOMETRY` on DuckDB is [#191](https://github.com/debussy-labs/debussy/issues/191).
