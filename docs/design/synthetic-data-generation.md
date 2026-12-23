# Synthetic data generation

Spec of [ADR-0035](../adr/0035-synthetic-data-generation-writes-to-the-source-deterministic-per-data-interval.md) (Proposed). When it ships, what users need moves to the wiki User's Guide and `docs/local.md`, and [`docs/schemas/synthetic_to_rdbms.schema.json`](../schemas/synthetic_to_rdbms.schema.json) stays as the published shape of the YAML.

## 1. A data generation pipeline type writes to the source, not to the layers

`synthetic_to_rdbms`, in a new package `src/debussy/pipeline/data_generation/`, writes into a MySQL, PostgreSQL or SQLite database. That database is then the source of an ordinary `rdbms_ingestion`, which does not change. The pipeline names its database in `target`, with a write connection distinct from the read-only connection an ingestion reads it with ([ADR-0026](../adr/0026-safe-by-default-read-only-extraction-checked-downloads-locked-dependencies.md)).

## 2. The data is declared in the movements, one movement per table

Each movement declares its columns, with ISO types only ([ADR-0036](../adr/0036-column-types-follow-iso-sql.md), [column types](../contract.md#column-types)): the pipeline type is new, so it has no `type_system` key, plus its `primary_key`, `foreign_keys`, `volume` (`initial`, `history`, a rate per minute, hour or day, `seasonality`), `updates` and `soft_deletes`. Each column has a generator from a closed set: `sequence`, `faker`, `choice`, `uniform`, `normal`, `lognormal`, `poisson`, `zipf`, `reference`, `created_at`, `updated_at`, `constant` and `callable`, with the modifiers `unique`, `round`, `min` and `max`. [`docs/schemas/synthetic_to_rdbms.schema.json`](../schemas/synthetic_to_rdbms.schema.json) publishes this shape for editors, tools and assistants. The pipeline's config class stays what validates a pipeline and writes its error messages, as for every pipeline type; tests keep the two in step.

```yaml
composition_type: synthetic_to_rdbms
name: shop
target: {type: postgresql, name: shop, connection: env:SHOP_WRITE}
generator: {seed: 42, locale: en_US}
pipeline: {id: shop, schedule: "@hourly", start_date: {year: 2026, month: 1, day: 1}}
movements:
  - name: customers
    primary_key: [customer_id]
    volume: {initial: 1000, history: 365d, per_day: 20}
    columns:
      - {name: customer_id, type: BIGINT, generator: {sequence: {}}}
      - {name: name, type: VARCHAR, generator: {faker: name}}
      - {name: created_at, type: TIMESTAMP, generator: {created_at: {}}}
      - {name: updated_at, type: TIMESTAMP, generator: {updated_at: {}}}
  - name: orders
    primary_key: [order_id]
    foreign_keys:
      - {columns: [customer_id], references: {movement: customers, columns: [customer_id]}}
    volume: {per_hour: {poisson: {lam: 50}}}
    columns:
      - {name: order_id, type: BIGINT, generator: {sequence: {}}}
      - {name: customer_id, type: BIGINT, generator: {reference: {zipf: {a: 1.3}}}}
      - {name: total, type: "DECIMAL(10, 2)", generator: {lognormal: {mean: 3.5, sigma: 0.8}, round: 2}}
      - {name: created_at, type: TIMESTAMP, generator: {created_at: {}}}
      - {name: updated_at, type: TIMESTAMP, generator: {updated_at: {}}}
    updates:
      fraction_per_window: 0.02
      columns: {total: {regenerate: true}}
```

## 3. A run generates its data interval, deterministically

- A run writes the rows created in `[data_interval_start, data_interval_end)`, plus the `updates` and `soft_deletes` of older rows, with `updated_at` in that window. The first run also writes `volume.initial`, with `created_at` spread over `volume.history`.
- Each task is seeded from `(generator.seed, movement, data_interval_start)` and writes by primary-key upsert. Rerunning a window writes the same rows, and backfills and `--resume` need no state.
- The row count of a table at time *t*, N(t), is a function of its `volume` and the seed. The ids of a window are `(N(start), N(end)]`, and a `reference` draws from `[1, N_parent(end)]`.
- Nothing reads the target database or passes data between tasks.

## 4. Foreign keys are real constraints, and parents are written first

- The first task of a run creates the tables, in topological order, with `PRIMARY KEY`, `NOT NULL`, indexes and `FOREIGN KEY ... REFERENCES` constraints.
- The composition chains each referenced movement's group before its referencing movements' groups, with `PWorkflowService.chain_tasks`. That method already chains movement groups on Airflow and in the local plan, so the core does not change. Movements without a relation still run in parallel.
- A self-reference only draws ids lower than the row's own.
- `debussy validate` refuses a cycle between movements, and `pipeline.split_by_movement: true` on a pipeline with foreign keys, since separate workflows cannot depend on each other ([ADR-0034](../adr/0034-play-is-the-models-public-verb-one-workflow-per-movement-on-request.md)).

## 5. Named actions and an engine of their own

([ADR-0008](../adr/0008-motifs-emit-named-actions-orchestrators-implement-them.md)).
- The motif emits `synthetic.prepare_target` (creates the tables; adds columns that are new and nullable) and `synthetic.generate` (generates one movement's window and upserts it in batches). `synthetic.reset`, which empties the tables, runs only when asked for explicitly.
- The local orchestrator implements them as functions, and Airflow runs them with `DebussyActionOperator`.
- The generation code is `src/debussy/engine/synthetic/`: numpy for volumes, distributions and keys, and Faker for realistic values. Both come in a new extra, `debussy[synthetic]` ([ADR-0013](../adr/0013-install-only-what-you-use-extras-per-cloud-and-engine.md)). Writing reuses the reverse ETL's batched upsert.

## 6. Python is an escape hatch, by importable name only

- A column generator, or a movement `generator`, may be `callable: {function: "package.module:function", params: {...}}`. It is never inline code, an expression or a file path.
- The function gets Debussy's seeded random generator, the window and the valid id range of each reference, so determinism holds.
- A movement generator returns the window's rows as a DataFrame. The movement still declares its columns and keys, and the rows are checked against them before they are written.

## Left open

For the implementation pull request: how a run asks for `synthetic.reset`, and the DDL of each type per database, which comes from the database registry ([ADR-0045](../adr/0045-each-database-has-one-entry-in-a-registry.md)). The glossary gets its terms (data generation, generator) when the pipeline type ships.
