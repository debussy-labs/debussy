# Contributing to Debussy

Thanks for your interest in Debussy! Contributions of every size are welcome: bug reports, documentation fixes, examples, new providers and engines.

Everyone taking part follows the [code of conduct](CODE_OF_CONDUCT.md). To report a security vulnerability, do not open an issue: follow the [security policy](SECURITY.md).

## Before you start

- **Bugs:** open a [GitHub issue](https://github.com/debussy-labs/debussy/issues) with the Debussy version, the orchestrator (Airflow or the `debussy` command), the pipeline YAML (without credentials) and the full error.
- **Features:** open an issue first to discuss the use case and the proposal with the maintainers, then fork the project and open a pull request. You can also find us on [Discord](https://discord.gg/etUmCjHMSt).
- **Refactors, tests, CI and docs work:** the "Enhancement or task" form.
- **Issue titles:** a bug says what goes wrong and when (*Reverse ETL to SQL Server fails when the table has no primary key*); anything else is an imperative sentence with the outcome (*Add Snowflake as a warehouse*), with a YAML key or pipeline type in backticks at the end when it helps. No `2.x:` or type prefixes in an issue title: maintainers set the labels, the milestone and the [roadmap](https://github.com/orgs/debussy-labs/projects/1) fields. Pull requests follow a different rule, below.

## Quick setup

```bash
git clone https://github.com/debussy-labs/debussy.git
cd debussy
uv venv --python 3.14 .venv
source .venv/bin/activate
uv pip install -e ".[gcp,nocloud]" --group dev
make check    # uv lock --check, ruff check, ruff format --check, pytest with coverage
```

This one environment runs the test suite. To try a branch by hand, use one virtual environment per orchestrator instead: one for the `debussy` command (for example `.venvs/debussy`, with the extras of your platform) and one for Airflow (`.venvs/debussy-airflow`, with the `airflow-*` extra). Airflow brings many dependencies and pins some of them, so keeping it apart means a local run sees the same packages as a user without Airflow. [docs/testing.md](docs/testing.md#22-for-each-branch) has the commands.

Debussy supports Python 3.11.5 and later. The floor is not 3.11.0 because the last `soupsieve` release for older 3.11 patches (2.10, reached through the `airflow-aws` extra) has known vulnerabilities (GHSA-7g44-g9rc-x53w, GHSA-6655-6qjp-jx7x, GHSA-mmhr-3c5m-f64f) and every fixed release needs 3.11.5+. The `airflow-aws` extra also requires `soupsieve>=4.0`. Keeping both lets a dependency audit run with no ignored findings; do not lower either without checking it.

`uv.lock` pins every package for every extra, and the "Dependency audit" workflow checks it for known vulnerabilities with no ignored findings. When you change the dependencies in `pyproject.toml`, run `uv lock` and commit the result (CI fails if the lock is out of date). The "Test from uv.lock" jobs run the suite on the locked versions, on Python 3.11.5 and 3.14. They do not install the `spark` extra (the end-to-end job covers it, and its tests need Maven) or `airflow-mysql` (its client library needs the MySQL headers to build), but both stay in the lock and in the audit. The CI pins in `ci/requirements-ci-*.txt` are separate: they follow Airflow's constraints, except for `pyarrow` (Airflow 3.4.1 pins a version with a known vulnerability), and come from `ci/compile.sh`.

The [Contributing Guide](https://github.com/debussy-labs/debussy/wiki/Contributing-Guide) in the wiki has the full setup (Airflow and the CI pins), the test suites, where to add things and how to run the examples. [docs/testing.md](docs/testing.md) lists what CI runs and how to test a branch by hand, locally and on Airflow.

## Standards and words

[CODING_STANDARDS.md](CODING_STANDARDS.md) has the rules reviews check: package layout, what the core may name, secrets, deprecations, tests and style. [GLOSSARY.md](GLOSSARY.md) defines the project's words, and [docs/contract.md](docs/contract.md) lists what users rely on: a change there keeps the old name working with a warning until 3.0. Decisions are recorded in [docs/adr/](docs/adr/README.md).

## Pull requests

- **Branch:** we recommend `type/issue-short-description`, for example `fix/237-sqlite-decimal`: the type is the one in the pull request title, and the description is two to five words in lower case, with hyphens. Leave the number out when there is no issue. No check enforces it, so there is no need to rename a branch that already has a pull request.
- **Title:** use [Conventional Commits](https://www.conventionalcommits.org/): `type(scope): description`, with the description in English, in the imperative and in lower case, for example `refactor(core): remove unused motif builder`. The types are `feat`, `fix`, `docs`, `refactor`, `perf`, `test`, `build`, `ci`, `chore`, `style` and `revert`; the scope is optional (a package or area such as `core`, `cli`, `spark`); add `!` before the colon for a breaking change (`feat(cli)!: ...`). Pull requests are squash merged (the only merge method), so the title is the commit message on `main`; commits inside your branch can use any style. The "Conventional title" check fails a pull request whose title does not match; editing the title runs it again.
- Fill in the pull request template. Keep each pull request to one focused change, with tests.
- Code, comments, commit messages and documentation are in English.
- Add an entry to `CHANGELOG.md` under "Unreleased" ([Keep a Changelog](https://keepachangelog.com/en/1.1.0/) format). A breaking change goes in "Breaking changes", with its migration step, and in `docs/migration.md` when users must act.
- A change to a generated DAG must be intended: regenerate the snapshots with `DEBUSSY_UPDATE_SNAPSHOTS=1 pytest tests/characterization` and explain the diff.
- CI must pass. The required status check is "Lint and test".

All submissions, including those by project members, require review.
