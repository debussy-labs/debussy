# ADR-0048: The agent skill ships as a plugin in this repository

- **Status**: Accepted
- **Date**: 2026-12-24

**Context.** A new user has to learn the environment file, the pipeline YAML and the order of the commands before the first run. Many work with an AI coding assistant, which can run the `debussy` command but does not know the workflow, what to ask, or how to read a failure. The commands of [ADR-0038](0038-the-cli-scaffolds-projects-and-pipelines-from-the-source.md) already write and check a project. What is missing is the knowledge of how to use them. It can be a skill (instructions the assistant reads), an MCP server (tools it calls), or both, here or in a repository of its own.

**Decision.** Debussy ships an agent skill that drives the `debussy` command on the user's machine, with the local orchestrator. It is a Claude Code plugin in this repository, `plugins/debussy/`, listed in `.claude-plugin/marketplace.json`. The skill has no code of its own: what it needs from Debussy is in the CLI, for everyone. So `debussy validate`, `debussy schema check` and `debussy env check` get a `--json` output, which is part of the [contract](../contract.md#json-output). The skill never asks for or reads a credential, and asks before a run that writes outside the local home. The plugin has the version of Debussy, and a release tags it `debussy--v<version>`, so other plugins can depend on it. CI checks that the plugin is valid, that the commands it names exist and that the skill's own commands run from SQLite to DuckDB.

**Consequences.** A pull request that changes a command changes the skill too, and a test fails when it does not. A release bumps two versions, which a test compares. An MCP server serves clients that cannot run commands, but it is one more process to install and does not teach the workflow: with the JSON output, it can be a thin layer later. The skill's rules on credentials are instructions to an assistant that runs as the user, not a barrier.

**References.** [#213](https://github.com/debussy-labs/debussy/pull/213), [#205](https://github.com/debussy-labs/debussy/issues/205), [docs/agent-skill.md](../agent-skill.md).
