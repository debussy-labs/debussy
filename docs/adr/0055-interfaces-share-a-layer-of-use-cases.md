# ADR-0055: Interfaces share a layer of use cases

- **Status**: Accepted
- **Date**: 2026-12-31

**Context.** What Debussy does for a user (plan, validate, run, check the environment, compare table definitions, migrate a project) was implemented in `cli/`, mixed with `argparse`, terminal questions and text output. An interface other than the terminal had nothing to call: the MCP server of [#217](https://github.com/debussy-labs/debussy/issues/217) would run the `debussy` command and read its JSON, a dependency between interfaces that the import tests cannot see.

**Decision.** A new top-level package, `application`, has the use cases, one module per subject. It comes right after `cli` in the order of [ADR-0042](0042-components-depend-in-one-direction-through-a-registry.md), which otherwise stays as it is. The interfaces are in one layer: each imports `application`, and none imports another or runs its commands. A use case takes values, or a frozen dataclass when there are many, and returns data; what a check returns has `ok` and `to_dict()`, the JSON that every interface gives. It does not print, ask, exit, or name an option: an `ApplicationError` says what is wrong, and the interface adds what to type. What must come from the user during a use case is a function that the interface passes. A use case with several steps is an iterator, so the interface shows each step as it ends. The packages below get no new protocols: they already have contracts and a registry.

**Consequences.** A new interface adds one package and repeats no rule. The use cases are tested without a terminal, and the JSON of a command cannot drift from what another interface gives. The CLI gains a layer to go through. `application` is internal: it is not in [docs/contract.md](../contract.md). A process still builds one pipeline at a time ([ADR-0031](0031-the-model-is-bound-to-a-build-context.md)) and loading one sets environment variables, so an interface that serves several requests at once runs each in a process of its own, until [#139](https://github.com/debussy-labs/debussy/issues/139).

**Known gap.** The logic of `debussy new` is still in `cli/new/`; the second pull request of [#278](https://github.com/debussy-labs/debussy/issues/278) moves it.

**References.** [#278](https://github.com/debussy-labs/debussy/issues/278), [ADR-0010](0010-a-local-orchestrator-and-a-cli-without-a-scheduler.md), [ADR-0042](0042-components-depend-in-one-direction-through-a-registry.md); `tests/test_dependencies.py`, `tests/test_application.py`.
