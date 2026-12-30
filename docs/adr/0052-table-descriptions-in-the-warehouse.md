# ADR-0052: Table descriptions in the warehouse

- **Status**: Accepted
- **Date**: 2026-12-30

**Context.** A column's meaning can disappear during ingestion. A table definition also needs a place for the description of the table. Some source comments contain internal notes that the warehouse's readers should never see.

**Decision.** Extend the neutral warehouse contract with an optional table description. The provider applies descriptions in its own dialect. Generation can copy a table comment when the extraction identifies one table. At run time a movement uses its definition by default. An explicit opt-in adds a task after the load to read the source catalog and fill omissions. The task runs after a load that might replace the schema, and only during execution so that building a plan or DAG needs no source connection.

**Consequences.** A definition can override individual source comments. Opting in adds a source connection and requires a catalog driver on the worker. Catalog and comment failures should warn without losing the loaded rows. A blank description does not request deletion.

**References.** [#225](https://github.com/debussy-labs/debussy/issues/225), [#245](https://github.com/debussy-labs/debussy/pull/245), [ADR-0012](0012-a-neutral-warehouse-contract.md), [Table and column descriptions](../local.md#table-and-column-descriptions).
