# ADR-0035: Synthetic data generation writes to the source, deterministic per data interval

- **Status**: Superseded by [ADR-0049](0049-synthetic-data-is-numbered-rows-written-to-the-source.md)
- **Date**: 2026-12-17

**Context.** Demos, workshops and tests of ingestion pipelines need a transactional source that looks real: related tables, realistic values and distributions, and new rows and updates arriving over time. Today such a source is built with one-off scripts outside Debussy. Those scripts are not incremental and not idempotent, and they rarely create the primary and foreign keys that data catalogs read from a source to show relationships. Debussy already has what such a generator needs around it: data intervals, both orchestrators, connections that keep secrets out of files ([ADR-0016](0016-secrets-never-in-files-credentials-staged-per-run.md)) and a batched upsert into MySQL, PostgreSQL and SQLite ([ADR-0022](0022-backend-neutral-reverse-etl-idempotent-per-run-date.md)). [#143](https://github.com/debussy-labs/debussy/issues/143) asks for it.

**Decision.** A new pipeline type, `synthetic_to_rdbms`, writes synthetic data into a MySQL, PostgreSQL or SQLite database, which an ordinary `rdbms_ingestion` then reads; it writes with a connection distinct from the ingestion's read-only one ([ADR-0026](0026-safe-by-default-read-only-extraction-checked-downloads-locked-dependencies.md)). Each movement declares one table: its columns, with ISO types ([ADR-0036](0036-column-types-follow-iso-sql.md)) and a generator from a closed set, its keys, volume, updates and soft deletes. A run generates the rows of its data interval, deterministically from a seed, and writes them by primary-key upsert, so reruns and backfills need no state. Foreign keys are real constraints, and parent tables are written first. The motif emits named actions ([ADR-0008](0008-motifs-emit-named-actions-orchestrators-implement-them.md)) run by a new engine, `debussy/engine/synthetic/` (numpy and Faker, in the `debussy[synthetic]` extra). Python generators are allowed by importable name only. The spec is [docs/design/synthetic-data-generation.md](../design/synthetic-data-generation.md); [`docs/schemas/synthetic_to_rdbms.schema.json`](../schemas/synthetic_to_rdbms.schema.json) publishes the YAML's shape for editors, tools and assistants.

**Consequences.**
- A realistic, incremental source becomes a pipeline YAML that `debussy validate` checks and both orchestrators run, and catalogs read its relationships from the database.
- Reruns and backfills are safe, as for the reverse ETL.
- Hard deletes are not generated (soft deletes are), and cycles between tables are not supported. Pipelines with foreign keys build one workflow.
- The generator does not learn from real data: it follows what the YAML declares.
- Faker is slow row by row, so the engine samples from seeded pools of values. Its throughput has to be measured before the docs quote any figure.
- Changing `generator.seed`, or `volume`, of a pipeline that has already run rewrites rows with other content, so the docs pair such a change with `synthetic.reset`.
- A document database target ([#146](https://github.com/debussy-labs/debussy/issues/146)) reuses the engine with another writer.
- Once released, the YAML keys and the schema are public ([docs/contract.md](../contract.md)) and follow the deprecation rules.

**References.** [#143](https://github.com/debussy-labs/debussy/issues/143), [#146](https://github.com/debussy-labs/debussy/issues/146).
