# ADR-0049: Synthetic data is numbered rows, written to the source

- **Status**: Accepted
- **Date**: 2026-12-29

**Context.** [ADR-0035](0035-synthetic-data-generation-writes-to-the-source-deterministic-per-data-interval.md) proposed the pipeline type `synthetic_to_rdbms`, for a source that looks real: related tables, realistic values, and new rows and updates arriving over time. Building it showed three things to decide differently. SQL Server, which the reverse ETL writes to since the database registry ([ADR-0045](0045-each-database-has-one-entry-in-a-registry.md)), was not a target. Seeding each run from its data interval makes the data depend on how the time is cut: a day in one run would differ from the same day in 24. And generators written in Python need rules of their own, such as what the function gets and how its rows are checked, before they become public.

**Decision.** This record supersedes ADR-0035. What stays:

- `synthetic_to_rdbms` writes to a database that an ordinary `rdbms_ingestion` then reads, with a connection distinct from the ingestion's read-only one ([ADR-0026](0026-safe-by-default-read-only-extraction-checked-downloads-locked-dependencies.md)).
- Each movement declares one table: its columns, with ISO types ([ADR-0036](0036-column-types-follow-iso-sql.md)) and a generator from a closed set, its keys, volume, updates and soft deletes. Foreign keys are real constraints, and parent tables are written first.
- Rows are written by a primary-key upsert, and no run reads the database or another run's state.
- The motif emits named actions ([ADR-0008](0008-motifs-emit-named-actions-orchestrators-implement-them.md)), which the engine `debussy/engine/synthetic/` runs (NumPy, and Faker in the `debussy[synthetic]` extra).

What changes:

- The targets are SQLite, MySQL, PostgreSQL and SQL Server.
- The rows of a table are numbered in the order they are created, and each value is a hash of the seed, the table, the column and the number of the row. The number of rows at a moment follows from the volume and the seed. So a value does not depend on the data interval that writes it, and a foreign key can point to a row that no task has to look up.
- Updates and soft deletes are drawn per data interval, numbered from the pipeline's `start_date`: the schedule has to be regular.
- There are no generators in Python yet: twelve built-in ones only.
- The descriptions of tables and columns become comments in the database, which data catalogs read.
- The keys are provisional in 2.0, as those for extending Debussy are: a minor release may change them.

**Consequences.** A realistic, incremental source is a YAML file that `debussy validate` checks and both orchestrators run, with the same rows on both. Reruns and backfills need no state, and hourly runs create the same rows as a daily one. The runs go in the order of their intervals. Running an old interval again takes the rows it writes back to that moment, so the ones after it have to run again too. A change of seed or volume gives other rows, so it goes with emptying the tables (the parameter `reset`). A new release of Faker may change its values for the same seed. The initial rows have dates before `start_date`, so the first ingestion of a generated source is a full load. Hard deletes and cycles between tables are not generated, and nothing is learned from real data. The upsert into SQL Server is one statement per row and is much slower than the others, so large volumes suit it badly.

**References.** [#143](https://github.com/debussy-labs/debussy/issues/143), [#144](https://github.com/debussy-labs/debussy/issues/144) (windows of bad data), [#146](https://github.com/debussy-labs/debussy/issues/146) (a document database as a target), [ADR-0035](0035-synthetic-data-generation-writes-to-the-source-deterministic-per-data-interval.md), [docs/local.md, Synthetic data](../local.md#synthetic-data), [`docs/schemas/synthetic_to_rdbms.schema.json`](../schemas/synthetic_to_rdbms.schema.json).
