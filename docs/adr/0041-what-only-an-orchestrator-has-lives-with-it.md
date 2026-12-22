# ADR-0041: What only an orchestrator has lives with it

- **Status**: Accepted
- **Date**: 2026-12-22
- **Supersedes**: [ADR-0009](0009-provider-operators-first-on-airflow-framework-code-as-fallback.md)

**Context.** [ADR-0009](0009-provider-operators-first-on-airflow-framework-code-as-fallback.md) put each provider's Airflow operators, hooks and connections in an `airflow.py` of the provider package. An operator is a concept of Airflow, not of the cloud, and each new orchestrator ([ADR-0029](0029-more-orchestrators-prefect-then-dagster-then-kestra.md)) would add a module of its own to every provider. The providers also knew which orchestrator ran them: they looked for a variable of Airflow and imported their Airflow module to read a credential.

**Decision.** On Airflow, actions still use the official provider operators and hooks whenever possible, and `DebussyActionOperator`, which runs Debussy's own function, stays the fallback, with a warning, when the provider package is missing or a setting forces it. The local orchestrator uses plain Python functions. What changes is the place: only `debussy/orchestrator/airflow/` imports Airflow, with one module per provider in `integrations/`. A provider imports no orchestrator. A function that needs a credential asks `debussy.connections.orchestrated`; an orchestrator that keeps connections declares a variable its tasks have and the module that reads them (`TASK_CONNECTIONS`), and outside such a task the provider uses its own settings. Orchestrator packages share the names of what they all have (`integrations/`, `connections.py`, `storages.py`) and keep the tool's own names for the rest (`dag/`, `operators/`).

**Consequences.** A new orchestrator adds one package and changes no provider. A provider's code is in two places when it has Airflow operators. The reader is loaded when it is used, so it works in any function a task runs, with nothing to register before. Every action may still need two implementations (Airflow and local).

**References.** [#195](https://github.com/debussy-labs/debussy/pull/195), [ADR-0042](0042-components-depend-in-one-direction-through-a-registry.md); `tests/test_provider_registry.py`, `tests/test_orchestrated_connections.py`.
