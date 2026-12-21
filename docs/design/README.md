# Design specs

The detailed specs of decisions that are recorded but not yet built: the shapes, tables, commands and defaults that a [Proposed ADR](../adr/README.md) needs and that would make the record too long. Each spec names its record, and the record links back to it.

The user documentation (`docs/contract.md`, `docs/local.md`, `docs/quickstart.md`, the wiki) describes only what a release does. When the code of a spec ships, its pull request moves what users need into those pages and deletes the spec, so this folder holds only what is still to build.

| Spec | Record |
|---|---|
| [Project and pipeline scaffolding](cli-scaffolding.md) | [ADR-0038](../adr/0038-the-cli-scaffolds-projects-and-pipelines-from-the-source.md) |
| [Synthetic data generation](synthetic-data-generation.md) | [ADR-0035](../adr/0035-synthetic-data-generation-writes-to-the-source-deterministic-per-data-interval.md) |
