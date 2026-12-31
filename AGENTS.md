# AGENTS.md

Guidance for AI coding agents working in this repository. People follow the same rules, from [CONTRIBUTING.md](CONTRIBUTING.md).

Debussy is a Python framework that builds data pipelines (ingestion, transformation, reverse ETL) from YAML or Python and runs them on Airflow or locally with the `debussy` command.

## Read first

- [README.md](README.md): what Debussy is and what it supports.
- [GLOSSARY.md](GLOSSARY.md): the project's words (composition, movement, phrase, motif, action, provider, declaration...). Use them.
- [CODING_STANDARDS.md](CODING_STANDARDS.md): how code is written here; reviews check it.
- [docs/architecture.md](docs/architecture.md) and [docs/adr/](docs/adr/README.md): how Debussy is built and why. Read the ADRs of the area you change.
- [docs/contract.md](docs/contract.md): what users rely on. A change there needs a deprecated alias, not a break.
- [docs/testing.md](docs/testing.md): what CI runs and how to test by hand.

## Setup and checks

```bash
uv venv --python 3.14 .venv && source .venv/bin/activate
uv pip install -e ".[nocloud]" --group dev    # or: make install
make check                                      # uv lock --check, ruff check, ruff format --check, pytest --cov
```

Run one test file while you work (`pytest tests/test_cli.py -q`), then `make check` before you push. Tests never reach a cloud or a database server: fake the client, or use SQLite and DuckDB.

## Rules that are easy to miss

- Code, comments, docstrings, commits, pull requests and docs are in English.
- The core (`src/debussy/core`) imports no orchestrator, engine or cloud SDK and names no provider; providers and engines declare what they add. Tests enforce it.
- Never write credentials, real project or bucket names, or hosts in code, tests, examples or logs. Use the placeholders the examples use.
- A change to a generated DAG changes its snapshot on purpose: `DEBUSSY_UPDATE_SNAPSHOTS=1 pytest tests/characterization`, then explain the diff.
- Name a branch `type/issue-short-description`, for example `fix/237-sqlite-decimal`, with the type of the pull request title and no number when there is no issue ([CONTRIBUTING.md](CONTRIBUTING.md#pull-requests)). Do not rename a branch that already has a pull request.
- Pull request titles follow Conventional Commits, `type(scope): description`, for example `fix(spark): pass the JDBC driver to the job`; the types are listed in [CONTRIBUTING.md](CONTRIBUTING.md#pull-requests) and a CI check fails any other title. Pull requests are squash merged, so the title is the commit on `main`; commits inside a branch can use any style. Issue titles are the opposite: an imperative sentence with no prefix.
- Every pull request adds a `CHANGELOG.md` entry under "Unreleased" and fills in the [pull request template](.github/pull_request_template.md).
- The agent skill (`plugins/debussy`) is for the users of Debussy, not for work on this repository. A change to a command, its options or its messages changes the skill too; `tests/test_agent_plugin.py` runs its commands.
- A decision that changes how Debussy is built gets an ADR; a new term gets a glossary entry.
