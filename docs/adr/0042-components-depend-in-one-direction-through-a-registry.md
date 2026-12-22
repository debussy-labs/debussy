# ADR-0042: Components depend in one direction, through a registry

- **Status**: Accepted
- **Date**: 2026-12-22
- **Supersedes**: [ADR-0011](0011-core-names-no-provider-declarations-and-guard-tests.md)

**Context.** [ADR-0011](0011-core-names-no-provider-declarations-and-guard-tests.md) kept the provider names out of the core with declarations, but the registries that list the packages were in the `__init__` of `provider`, `engine`, `pipeline` and `orchestrator`, and the neutral `routing/` and `connections/` were inside `provider/`. So `core` imported the four packages that import it, and a change in any of the five could reach the others.

**Decision.** The top-level packages of `debussy` form a directed acyclic graph (the Acyclic Dependencies Principle): `cli`, `orchestrator`, `provider` and `pipeline`, `engine`, `connections`, `routing`, `core`, `registry`, each importing only the ones after it. `registry` lists the packages by import path, loads them when a declaration is read, and imports none. `routing` and `connections` are packages of their own, since they change for different reasons; `connections` imports `routing`, never the reverse. The rest of ADR-0011 stays: core contains no provider, cloud or warehouse names; each provider package declares what it offers (`WAREHOUSES`, `LOCAL_ACTIONS`, `SCAFFOLD`, `STORAGE_SCHEMES`, `SPARK_RUNNERS`, `EXTRAS`...) and core, the routers and the orchestrators read the declarations; code that must pick the local provider calls `debussy.registry.providers.local()`; providers are grouped by kind (`cloud/`, `platform/`, `transfer/`). Tests enforce it: `tests/test_dependencies.py` fails on a cycle, of modules or of top-level packages, and on an import of a layer above, and `tests/test_provider_registry.py` on a provider imported or named where it may not be.

**Consequences.** A change in a provider reaches only the Airflow integrations. Adding a cloud or a warehouse touches its own package, a line in the registry and, for native operators, its Airflow integration. Loading by name is an indirection contributors must learn (wiki "Where to add things"), and the import graph does not show it.

**Known gap (2026-12-22).** `engine/` is outside the provider guard tests: it names `ingres` and points at the Actian package by string. Follow-up: extend the name test to `engine` and `orchestrator` once [ADR-0037](0037-a-database-registry-in-2-0.md)'s registry removes the database names from them.

**References.** [#194](https://github.com/debussy-labs/debussy/pull/194), [#195](https://github.com/debussy-labs/debussy/pull/195), [ADR-0041](0041-what-only-an-orchestrator-has-lives-with-it.md); `tests/test_dependencies.py`, `tests/test_provider_registry.py`.
