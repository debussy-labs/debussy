# The agent skill

Debussy has an [agent skill](https://platform.claude.com/docs/en/agents-and-tools/agent-skills/overview): instructions that teach an AI coding assistant to create, check and run Debussy projects with the `debussy` command. You say what you need, and the assistant runs the commands on your machine, with the local orchestrator.

It is a [Claude Code](https://code.claude.com/docs/en/overview) plugin in this repository, [`plugins/debussy`](https://github.com/debussy-labs/debussy/tree/main/plugins/debussy), so it changes in the same pull request as the commands it uses ([ADR-0048](adr/0048-the-agent-skill-ships-as-a-plugin-in-this-repository.md)).

## Install

In Claude Code:

```
/plugin marketplace add debussy-labs/debussy
/plugin install debussy@debussy-labs
```

Then say what you need, such as:

- *Create a database with a year of orders of a small shop, load it into DuckDB, and send the customers to another database.*
- *How much do we sell per day, and to which customers? Build the tables that answer it.*
- *Ingest the customers and orders tables of my MySQL database into DuckDB, every day.*
- *Send the customers table back to the CRM's database.*
- *The source got a new column. Update the pipeline.*

The assistant uses the skill when a request fits it. `/debussy:pipelines` calls it by name.

The skill needs Debussy 2.0.0rc3 or later, with `debussy new` and `--json`, and a later one for synthetic data and SQL transformations. If Debussy is missing or older, it installs the latest in the project's virtual environment.

Another assistant that reads agent skills (a folder with a `SKILL.md`) can use a copy of [`plugins/debussy/skills/pipelines`](https://github.com/debussy-labs/debussy/tree/main/plugins/debussy/skills/pipelines). CI checks only the Claude Code plugin.

## What it does

It takes you from nothing to a run: `new project`, `new pipeline`, `schema check`, `validate`, `plan` and `run`, for an `rdbms_ingestion` and for both types of reverse ETL ([Running pipelines locally](local.md)). On the way it asks what changes the result: which tables, how each one is loaded, the types that need a choice, and which personal data to leave out. When a command fails, it knows what the error means and how to fix it.

With no source to read, it makes one. It asks what the data is for, proposes the tables, their relations, the number of rows and how they change, and writes a [`synthetic_to_rdbms`](local.md#synthetic-data) pipeline that fills a database of your choice. Then it ingests that database as any other source.

After an ingestion, it asks which questions the data should answer, proposes the tables and the definition of each metric, and writes a [`sql_transformation`](local.md#sql-transformations) pipeline: the last version of each row, the joins and the metrics. It compares the totals with the source tables before it shows them.

It does not deploy to Airflow.

## Credentials

The skill tells the assistant never to ask for a password in the conversation and never to read one. You write the connection to a file of your own, outside the project, and the assistant loads the file and uses the connection's id (`DEBUSSY__CONNECTION__<ID>`). Debussy's own messages do not show the host, the user or the password of a source.

These are instructions, not a lock: the assistant runs commands as you, so what you can read, it can. Keep the file out of its folders, review the commands it asks to run, and use a database user that can only read.

## What it asks before

- A run that writes outside the [local home](local.md#the-local-home): every reverse ETL, synthetic data, and an ingestion without `--local`. Give synthetic data a database of its own: it replaces the rows that have the same keys.
- `debussy env create`, which creates buckets and schemas.
- Overwriting a pipeline (`--force`), deleting the local warehouse, or emptying the tables of synthetic data.

## Versions

The plugin has the version of Debussy, written as a semantic version: 2.0.0rc3 is `2.0.0-rc.3`. The marketplace installs the plugin from the branch `plugin-release`, which each final release moves to its commit, so the skill you get uses only commands that are published. A pre-release does not move it. To follow the development instead, clone the repository and start Claude Code with `claude --plugin-dir plugins/debussy`.

Each release gets the tag `debussy--v<version>`, so [a plugin that depends on it](https://code.claude.com/docs/en/plugins/dependencies) can ask for a range, such as `{"name": "debussy", "marketplace": "debussy-labs", "version": "^2.0.0"}`.

## JSON for scripts and CI

The skill reads the results of `debussy validate`, `debussy schema check` and `debussy env check` with `--json`, and so can your scripts. [What you can rely on](contract.md#json-output) has the fields.
