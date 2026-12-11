# Contributing to Debussy

Thanks for your interest in Debussy! Contributions of every size are welcome: bug reports, documentation fixes, examples, new providers and engines.

Everyone taking part follows the [code of conduct](CODE_OF_CONDUCT.md). To report a security vulnerability, do not open an issue: follow the [security policy](SECURITY.md).

## Before you start

- **Bugs:** open a [GitHub issue](https://github.com/debussy-labs/debussy/issues) with the Debussy version, the orchestrator (Airflow or the `debussy` command), the pipeline YAML (without credentials) and the full error.
- **Features:** open an issue first to discuss the use case and the proposal with the maintainers, then fork the project and open a pull request. You can also find us on [Discord](https://discord.gg/FpNX79pY).

## Quick setup

```bash
git clone https://github.com/debussy-labs/debussy.git
cd debussy
uv venv --python 3.13 .venv
source .venv/bin/activate
uv pip install -e ".[gcp,nocloud]" pytest
pytest
uvx ruff check . && uvx ruff format --check .
```

The [Contributing Guide](https://github.com/debussy-labs/debussy/wiki/Contributing-Guide) in the wiki has the full setup (Airflow and the CI pins), the test suites, where to add things, the code layout rules and how to run the examples.

## Pull requests

- Keep each pull request to one focused change, with tests.
- Code, comments, commit messages and documentation are in English.
- Add an entry to `CHANGELOG.md` under "Unreleased" ([Keep a Changelog](https://keepachangelog.com/en/1.1.0/) format). A breaking change goes in "Breaking changes", with its migration step, and in `docs/migration.md` when users must act.
- A change to a generated DAG must be intended: regenerate the snapshots with `DEBUSSY_UPDATE_SNAPSHOTS=1 pytest tests/characterization` and explain the diff.
- CI must pass. The required status check is "Lint and test".

All submissions, including those by project members, require review.
