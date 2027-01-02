# Architecture Decision Records

These records explain why Debussy is built the way it is: each one is a decision that shapes the architecture, the public interface or the way the project works, with the context that led to it and its consequences. Bug fixes and one-off choices stay in the [CHANGELOG](../../CHANGELOG.md) and the pull requests. [docs/architecture.md](../architecture.md) shows the resulting structure in diagrams.

The records from 0002 to 0033 were written in December 2026 from the history of the 2.0 line (decision notes, plans and pull requests), with their original dates, and checked against the code of 2.0.0rc2 in an architecture review.

## Format

Each record follows a lightweight [Michael Nygard](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions) template:

- **Status**: Proposed, Accepted, Superseded by ADR-NNNN, or Deprecated.
- **Date**: when the decision was taken, not when it was written down.
- **Context**: the problem and the forces at play.
- **Decision**: what was decided, in the active voice.
- **Consequences**: what gets easier, what gets harder, what is left open.
- **References**: pull requests, docs, wiki pages.

A record may also have a **Known gap** paragraph, when the code does not yet follow the decision; it names the follow-up and goes away when that is done.

## Lifecycle

- A pull request that takes a decision of this kind adds a record, numbered after the last one, as `NNNN-short-title.md`, and adds it to the index below.
- A **Proposed** record becomes **Accepted** by changing its Status line and adding the pull request to References; nothing else in it changes.
- A record keeps only the decision. When building it needs a detailed spec (shapes, tables, commands, defaults), the spec goes to [`docs/design/`](../design/README.md) and the record links it; the pull request that ships the code moves the spec into the user documentation and deletes it.
- A decision that differs from an existing record is a **new** record. The old one's Status becomes "Superseded by ADR-NNNN", with a link to the new record, its text stays as it was, and the new one says which record it supersedes.

## Template

```markdown
# ADR-NNNN: Title in sentence case

- **Status**: Proposed
- **Date**: YYYY-MM-DD

**Context.** ...

**Decision.** ...

**Consequences.** ...

**References.** ...
```

## Index

| # | Title | Status | Date |
|---|---|---|---|
| [0001](0001-record-architecture-decisions.md) | Record architecture decisions | Accepted | 2026-12-16 |
| [0002](0002-freeze-1-x-and-start-a-2-0-line-for-airflow-3.md) | Freeze 1.x and start a 2.0 line for Airflow 3 | Accepted | 2026-11-27 |
| [0003](0003-one-package-named-debussy-without-1-x-shims.md) | One package named `debussy`, without 1.x shims | Accepted | 2026-11-27 |
| [0004](0004-characterization-tests-before-refactoring.md) | Characterization tests before refactoring | Accepted | 2026-11-27 (Phase 0) |
| [0005](0005-pre-releases-per-phase-published-from-tags.md) | Pre-releases per phase, published from tags | Accepted | 2026-11-28 |
| [0006](0006-a-semantic-model-composition-movement-phrase-motif.md) | A semantic model: composition, movement, phrase, motif | Accepted | 1.x; restated in Phase 4 (#81) |
| [0007](0007-yaml-first-python-second-one-load-dags.md) | YAML first, Python second, one `load_dags` | Accepted | Phase 1 (2026-11) |
| [0008](0008-motifs-emit-named-actions-orchestrators-implement-them.md) | Motifs emit named actions; orchestrators implement them | Accepted | 2026-12-04 (pattern started in Phase 2) |
| [0009](0009-provider-operators-first-on-airflow-framework-code-as-fallback.md) | Provider operators first on Airflow, framework code as fallback | Superseded by [0041](0041-what-only-an-orchestrator-has-lives-with-it.md) | 2026-12-04 |
| [0010](0010-a-local-orchestrator-and-a-cli-without-a-scheduler.md) | A local orchestrator and a CLI, without a scheduler | Accepted | Phase 3 (2026-11/12) |
| [0011](0011-core-names-no-provider-declarations-and-guard-tests.md) | Core names no provider: declarations and guard tests | Superseded by [0042](0042-components-depend-in-one-direction-through-a-registry.md) | 2026-12-07/08 |
| [0012](0012-a-neutral-warehouse-contract.md) | A neutral warehouse contract | Accepted | 2026-12-07 |
| [0013](0013-install-only-what-you-use-extras-per-cloud-and-engine.md) | Install only what you use: extras per cloud and engine | Accepted | Phase 2 (2026-11) |
| [0014](0014-an-opinionated-layer-model-tracer.md) | An opinionated layer model: TRACER | Accepted | 2026-12-07 |
| [0015](0015-the-environment-file-is-the-platform.md) | The environment file is the platform | Accepted | 2026-12-12 |
| [0016](0016-secrets-never-in-files-credentials-staged-per-run.md) | Secrets never in files; credentials staged per run | Accepted | 2026-12-08 |
| [0017](0017-spark-as-an-engine-with-pluggable-runners.md) | Spark as an engine with pluggable runners | Accepted | 2026-12-08 |
| [0018](0018-pandas-is-the-in-process-default-engine-without-settings.md) | pandas is the in-process default engine, without settings | Accepted | 2026-12-09 |
| [0019](0019-code-layout-rules-enforced-by-a-test.md) | Code layout rules enforced by a test | Accepted | 2026-12-08/09 |
| [0020](0020-neutral-yaml-keys-old-keys-deprecated-until-3-0.md) | Neutral YAML keys; old keys deprecated until 3.0 | Accepted | 2026-12-09/10 |
| [0021](0021-debussy-migrate-upgrades-1-x-projects-with-text-edits.md) | `debussy migrate` upgrades 1.x projects with text edits | Accepted | 2026-12-09/10 |
| [0022](0022-backend-neutral-reverse-etl-idempotent-per-run-date.md) | Backend-neutral reverse ETL, idempotent per run date | Accepted | 2026-12-03 (neutrality), 2026-12-12 (idempotency) |
| [0023](0023-database-drivers-with-an-ordered-fallback.md) | Database drivers with an ordered fallback | Accepted | 2026-12-11 |
| [0024](0024-actian-as-a-first-class-source-and-warehouse.md) | Actian as a first-class source and warehouse | Accepted | 2026-12-11 |
| [0025](0025-examples-are-a-tested-contract-the-end-to-end-matrix.md) | Examples are a tested contract; the end-to-end matrix | Accepted | 2026-12-11/12 |
| [0026](0026-safe-by-default-read-only-extraction-checked-downloads-locked-dependencies.md) | Safe by default: read-only extraction, checked downloads, locked dependencies | Accepted | 2026-12-10 to 2026-12-14 |
| [0027](0027-documentation-versioned-docs-in-the-repo-reference-in-the-wiki.md) | Documentation: versioned docs in the repo, reference in the wiki | Accepted | 2026-12-07 (README stays short), 2026-12-16 (overhaul) |
| [0028](0028-dbt-stays-1-x-and-airflow-only-in-2-0-transformation-engines-in-2-1.md) | dbt stays 1.x and Airflow-only in 2.0; transformation engines in 2.1 | Superseded by [0040](0040-dbt-1-x-runs-on-airflow-and-in-debussy-run.md) | 2026-12-14 |
| [0029](0029-more-orchestrators-prefect-then-dagster-then-kestra.md) | More orchestrators: Prefect, then Dagster, then Kestra | Proposed | 2026-12-03 |
| [0030](0030-new-databases-through-a-registry-in-2-1.md) | New databases through a registry, in 2.1 | Superseded by [0037](0037-a-database-registry-in-2-0.md) | 2026-12-10 |
| [0031](0031-dependency-injection-through-a-process-wide-inject-container.md) | Dependency injection through a process-wide `inject` container | Proposed | 2026-12-16 (mechanism inherited from 1.x) |
| [0032](0032-environment-values-are-exported-as-debussy-variables.md) | Environment values are exported as `DEBUSSY__*` variables | Proposed | 2026-12-16 (behavior since #77) |
| [0033](0033-column-types-use-the-bigquery-standard-sql-names.md) | Column types use the BigQuery Standard SQL names | Superseded by [0036](0036-column-types-follow-iso-sql.md) | 2026-12-16 (behavior since #76) |
| [0034](0034-play-is-the-models-public-verb-one-workflow-per-movement-on-request.md) | `play` is the model's public verb; one workflow per movement on request | Accepted | 2026-12-16 |
| [0035](0035-synthetic-data-generation-writes-to-the-source-deterministic-per-data-interval.md) | Synthetic data generation writes to the source, deterministic per data interval | Superseded by [0049](0049-synthetic-data-is-numbered-rows-written-to-the-source.md) | 2026-12-17 |
| [0036](0036-column-types-follow-iso-sql.md) | Column types follow ISO SQL; BigQuery names until 3.0 | Accepted | 2026-12-17 |
| [0037](0037-a-database-registry-in-2-0.md) | A database registry in 2.0; new databases in 2.1 | Superseded by [0045](0045-each-database-has-one-entry-in-a-registry.md) | 2026-12-17 |
| [0038](0038-the-cli-scaffolds-projects-and-pipelines-from-the-source.md) | The CLI scaffolds projects and pipelines from the source | Accepted | 2026-12-17 |
| [0039](0039-warehouse-ingestion-replaces-bigquery-ingestion.md) | `warehouse_ingestion` replaces `bigquery_ingestion` | Proposed | 2026-12-17 |
| [0040](0040-dbt-1-x-runs-on-airflow-and-in-debussy-run.md) | dbt 1.x runs on Airflow and in `debussy run`; dbt v2 later | Accepted | 2026-12-17 |
| [0041](0041-what-only-an-orchestrator-has-lives-with-it.md) | What only an orchestrator has lives with it | Accepted | 2026-12-22 |
| [0042](0042-components-depend-in-one-direction-through-a-registry.md) | Components depend in one direction, through a registry | Accepted | 2026-12-22 |
| [0043](0043-the-package-lives-in-src.md) | The package lives in `src/` | Accepted | 2026-12-22 |
| [0044](0044-packages-are-found-through-entry-points.md) | Packages are found through entry points | Accepted | 2026-12-22 |
| [0045](0045-each-database-has-one-entry-in-a-registry.md) | Each database has one entry in a registry | Accepted | 2026-12-22 |
| [0046](0046-times-finer-than-microseconds-are-text-in-the-raw-vault.md) | Times finer than microseconds are text in the raw vault | Accepted | 2026-12-23 |
| [0047](0047-sql-transformations-run-on-the-warehouse-without-dbt.md) | SQL transformations run on the warehouse, without dbt | Accepted | 2026-12-23 |
| [0049](0049-synthetic-data-is-numbered-rows-written-to-the-source.md) | Synthetic data is numbered rows, written to the source | Accepted | 2026-12-29 |
| [0050](0050-a-python-function-may-give-a-synthetic-value.md) | A Python function may give a synthetic value | Accepted | 2026-12-29 |
| [0051](0051-synthetic-rows-may-follow-a-parent-or-be-listed.md) | Synthetic rows may follow a parent or be listed | Accepted | 2026-12-29 |
| [0052](0052-table-descriptions-in-the-warehouse.md) | Table descriptions in the warehouse | Accepted | 2026-12-30 |
| [0054](0054-models-are-declared-and-debussy-writes-their-sql.md) | Data vaults and star schemas are declared, and Debussy writes their SQL | Accepted | 2026-12-30 |
| [0055](0055-interfaces-share-a-layer-of-use-cases.md) | Interfaces share a layer of use cases | Accepted | 2026-12-31 |
| [0057](0057-a-desktop-app-in-qt.md) | A desktop app in Qt creates and runs pipelines | Accepted | 2026-12-31 |
| [0058](0058-connections-in-the-system-vault.md) | Connections of a user live in the vault of the system | Accepted | 2027-01-02 |
