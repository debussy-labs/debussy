# ADR-0053: Serve one local project over MCP

- **Status**: Proposed
- **Date**: 2026-12-30

**Context.** Some desktop assistants can connect to a local Model Context Protocol server but cannot run a shell command. An ingestion may outlive one call. Pipeline output on the protocol stream would corrupt messages. The same pipeline can access different resources depending on its configuration.

**Decision.** Put the server in the CLI behind the optional `mcp` extra. The client chooses one trusted project at launch. Each tool runs a fixed command in a child process or reads and edits a named definition. The server keeps standard output for the protocol, returns selected CLI data and tracks one run per session. Require a separate approval through the client for runs, edits and provisioning. Follow the workflow of the [proposed pipelines skill](https://github.com/debussy-labs/debussy/pull/216), with host confirmation even for local runs.

**Consequences.** The CLI remains the implementation of the commands. Clients need form elicitation for privileged operations. The owner must trust the client, project and configured connections. The interface is provisional. The skill is still in review, so its workflow instructions are adapted here pending a shared release. A hosted service and cross-session run management are outside this decision.

**References.** [#217](https://github.com/debussy-labs/debussy/issues/217), [ADR-0013](0013-install-only-what-you-use-extras-per-cloud-and-engine.md), [MCP guide](../mcp.md).
