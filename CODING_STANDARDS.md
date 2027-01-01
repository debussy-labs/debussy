# Coding standards

How code is written in this repository. Reviews check pull requests against this file. Rules marked **(test)** are enforced by a test, so CI fails when they break; the others are checked in review.

The words used here (composition, motif, action, provider, declaration...) are defined in [GLOSSARY.md](GLOSSARY.md). The decisions behind the rules are in [docs/adr/](docs/adr/README.md). Where each package lives, and where to add a new pipeline type, provider, engine or warehouse, is in the [Contributing Guide](https://github.com/debussy-labs/debussy/wiki/Contributing-Guide#code-structure).

- [Language](#language)
- [Package layout](#package-layout)
- [What each part may know](#what-each-part-may-know)
- [Secrets and credentials](#secrets-and-credentials)
- [Public names and deprecation](#public-names-and-deprecation)
- [Tests](#tests)
- [Style, lint and types](#style-lint-and-types)
- [Documentation](#documentation)

## Language

Code, comments, docstrings, commit messages, pull requests, issues and documentation are in English.

## Package layout

These keep the package easy to navigate as it grows ([ADR-0019](docs/adr/0019-code-layout-rules-enforced-by-a-test.md)). `tests/test_code_layout.py` enforces size, depth and names.

**The package is in `src/debussy/` (test).** Tests, examples and tools stay outside `src/` and import the installed package ([ADR-0043](docs/adr/0043-the-package-lives-in-src.md)). Package paths below, such as `core/model/`, start there.

**Size and depth (test).** A folder holds 5 to 15 items, the package is 2 to 4 levels deep, and a module has 200 to 500 lines, 600 at most. The test fails at more than 15 items, more than 4 levels or more than 600 lines. The domain beats the size: a small module that is one concept stays on its own, and a split follows the concepts, not the line count.

**Names do not repeat their package (test).** No module or package repeats a name already in its import path: `debussy.core.config.environment` holds `ConfigEnvironment` in its `__init__.py` instead of an `environment/environment.py`, and the reverse ETL's movement is `pipeline/reverse_etl/movement.py`, not `pipeline/reverse_etl/movement/reverse_etl.py`. Name a module for what it holds inside its package.

**Where code goes.**

- `core/model/` is the semantic model, one module per concept (composition, movement, phrase, motif), and nothing specific to a pipeline type.
- `core/contracts/` is what orchestrators and providers implement: the task contract, one module per family of named actions (`actions/warehouse.py`, `actions/spark.py`...), the table definition and the workflow service.
- `core/config/` reads the environment and the pipeline YAML; `core/lifecycle.py` has the start and end every pipeline shares.
- `pipeline/` has one package per pipeline type at its root; a pipeline type uses a folder for a layer (`motif/`, `phrase/`) only when it has more than one module.
- `application/` has what Debussy does for a user, one module per subject, and `interface/` has one package per interface, with only what it needs to ask and to show; for `interface/cli/`, that is arguments, questions, text and exit codes ([ADR-0055](docs/adr/0055-interfaces-share-a-layer-of-use-cases.md)).
- `orchestrator/local/` stays minimal: no scheduler ([ADR-0010](docs/adr/0010-a-local-orchestrator-and-a-cli-without-a-scheduler.md)).
- Only `orchestrator/airflow/` imports Airflow **(test)**. What Airflow alone has for a provider (operators, hooks, its connections) is in `orchestrator/airflow/integrations/<provider>.py`, and what the relational databases need, their connections and small functions such as a value conversion, in `integrations/rdbms.py`; a database that needs operators of its own gets a module, and a provider imports no orchestrator ([ADR-0041](docs/adr/0041-what-only-an-orchestrator-has-lives-with-it.md)).
- An orchestrator's package uses the same names as the others for what they all have (`integrations/`, `connections.py`, `storages.py`), and the tool's own names for what only it has (`dag/`, `operators/`).
- A new provider, engine, pipeline type, orchestrator or Airflow integration is named in the entry points of `pyproject.toml` **(test)**. `registry/` reads them, Debussy's own and other distributions', and imports none of the packages ([ADR-0044](docs/adr/0044-packages-are-found-through-entry-points.md)).

**Protocols live with who defines them.** A phrase or motif protocol goes in the package of the consumer that accepts several implementations of it (`debussy.pipeline.<type>.protocols`). When it gets consumers in more than one pipeline type, it moves up to `debussy.core.model` as a generic role.

## What each part may know

**Imports have no cycles (test).** No module imports itself through others, not even with an import inside a function, and a component imports only the ones below it. The same holds for the top-level folders ([ADR-0042](docs/adr/0042-components-depend-in-one-direction-through-a-registry.md)). `tests/test_dependencies.py` has the layers, from `cli` down to `core` and `registry`; the [first diagram](docs/architecture.md#1-packages-and-dependencies) shows them. When two modules need each other, move what both use to a module below them.

**The core imports no orchestrator, engine or cloud SDK (test).** `tests/test_core_imports.py` blocks `airflow` and `google` while importing `debussy.core`, and the CI job "Core without Airflow" runs the suite without Airflow.

**The core names nothing it does not own (test).** No provider, cloud, warehouse, engine or pipeline type appears in the core's code ([ADR-0042](docs/adr/0042-components-depend-in-one-direction-through-a-registry.md)). Providers and engines declare what they add (`WAREHOUSES`, `STORAGE_SCHEMES`, `SCAFFOLD`, `SPARK_RUNNERS`, `ENVIRONMENT`...), and the core reads the declarations. `tests/test_provider_registry.py` enforces it.

**A use case knows no interface (test).** Nothing in `application/` prints, asks, reads arguments or names an option in a message: it returns data or raises an `ApplicationError`, and the interface adds what to type. An interface never imports another, nor runs its commands ([ADR-0055](docs/adr/0055-interfaces-share-a-layer-of-use-cases.md)). `tests/test_application.py` and `tests/test_dependencies.py` enforce it.

**Engines, orchestrators, pipelines, the use cases and the CLI import no provider package (test).** They reach a provider through the routers in `debussy.routing` and the declarations. The Airflow integrations are the exception: they wrap the provider's own functions.

**Engines and orchestrators name no provider or database (test).** They read a database's drivers, statements and types from its entry in the registry (`debussy.routing.rdbms`, [ADR-0045](docs/adr/0045-each-database-has-one-entry-in-a-registry.md)). The Airflow integrations, the Spark jobs (which run where Debussy is not installed) and the dbt modules are the exceptions, listed in `tests/test_provider_registry.py`.

**A new relational database is a source and a destination (test).** Its entry has an `upsert_statement`, so a synthetic data pipeline and a reverse ETL can write to it. Ingres is the only exception, until it can be written to ([#234](https://github.com/debussy-labs/debussy/issues/234)).

**Motifs emit named actions.** A motif describes its work as `TaskSpec` objects: a Python callable, or a named action with plain params ([ADR-0008](docs/adr/0008-motifs-emit-named-actions-orchestrators-implement-them.md)). Each orchestrator implements the action with what it has: a provider operator on Airflow where one exists, a Python function locally. A motif that emits neutral actions has a neutral name (`LoadStorageToTableMotif`, not `LoadGcsToBigQueryMotif`).

**Engines.** An engine that runs outside the task (Spark) has an `engines.<name>` section in the environment, declared by its package. An engine that runs in the task's process (pandas) has none: process-wide settings would leak into every other task, and tuning such as a chunk size belongs to the pipeline ([ADR-0018](docs/adr/0018-pandas-is-the-in-process-default-engine-without-settings.md)).

## Secrets and credentials

The design is in [SECURITY.md](SECURITY.md#how-debussy-handles-credentials) and [ADR-0016](docs/adr/0016-secrets-never-in-files-credentials-staged-per-run.md). In code:

- A pipeline or environment file names a connection (a connection id, `env:<VARIABLE>`, `file:<path>` or a secret manager reference), never a secret. Resolve it with `debussy.connections`, not by reading variables by hand.
- A secret value is never logged, printed, put in an exception message or returned by `repr()`. Hosts and user names from connection settings stay out of logs too.
- A secret is never passed on a command line. A Spark job gets its secret properties in an environment variable (`DEBUSSY__SPARK__SECRET_PROPERTIES`) and its connections in a temporary credentials file that a task deletes whatever the outcome.
- Downloads (JARs, drivers) are pinned by version and checked against a SHA-256; a file that differs is deleted ([ADR-0026](docs/adr/0026-safe-by-default-read-only-extraction-checked-downloads-locked-dependencies.md)).
- Extraction sessions on a source database are read-only.
- Examples and tests use placeholders (`my-gcp-project`, `my-company-debussy`) and throwaway credentials, never real names.

## Public names and deprecation

What users may rely on is listed in [docs/contract.md](docs/contract.md). For a change to anything listed there:

- Prefer adding to changing. A renamed key, argument or class keeps its old name as an alias that warns with `debussy.core.deprecation.deprecated()` (a `DebussyDeprecationWarning`) until 3.0, and `debussy migrate` rewrites it when it is in YAML or a DAG file ([ADR-0020](docs/adr/0020-neutral-yaml-keys-old-keys-deprecated-until-3-0.md)). Giving both the old and the new name is an error.
- List the change in `CHANGELOG.md` ("Deprecated", or "Breaking changes" with its migration step) and in [docs/contract.md](docs/contract.md#deprecated-names).
- Never hide a warning that a dependency emits: migrate the code that causes it.

## Tests

- Every change comes with tests. A bug fix starts with a test that fails without it.
- **No test reaches a cloud or a database server.** Cloud clients are faked (S3, ADLS), and databases are SQLite and DuckDB. Real services are tested by hand, as [docs/testing.md](docs/testing.md) describes.
- **A test that needs an optional package skips without it.** CI runs jobs without Airflow and without DuckDB: import such packages inside the test with `pytest.importorskip`, not at module level.
- **Examples are a tested contract** ([ADR-0025](docs/adr/0025-examples-are-a-tested-contract-the-end-to-end-matrix.md)). A new pipeline type or flow gets an example, the example gets a snapshot (`tests/characterization`) and, when it can run without a cloud, a case in the end-to-end matrix (`tests/e2e/matrix.py`).
- **A change to a generated DAG is intended.** Regenerate the snapshots with `DEBUSSY_UPDATE_SNAPSHOTS=1 pytest tests/characterization` (and `tests/migrate` for the `debussy migrate` golden files), review the diff, and explain it in the pull request.
- Characterization tests come before a refactor of code without tests ([ADR-0004](docs/adr/0004-characterization-tests-before-refactoring.md)).

## Style, lint and types

- [ruff](https://docs.astral.sh/ruff/) lints and formats, configured in `pyproject.toml`: pycodestyle, pyflakes, import order, pyupgrade, bugbear, simplify, comprehensions, performance, pytest style, bandit (`S`) and docstrings (`D`). Line length 88.
- Silence a false positive with `# noqa: <code>` and the reason on the same line or above it; a file-wide exception goes in `per-file-ignores` with a comment.
- Docstrings follow the Google convention. Public modules, classes and functions of `src/debussy/core/model` must have one (D1); elsewhere a missing docstring is allowed until each package is done, but new public code should have one.
- [ty](https://docs.astral.sh/ty/) checks types (`make ty`). It does not block CI yet; do not add new findings.
- Python 3.11.5 is the floor: use what 3.11 has, not newer syntax.
- Dependencies are locked in `uv.lock`: after a change to `pyproject.toml`, run `uv lock` and commit it.
- `make check` runs what the "Lint and test" job runs, with the coverage. Run it before pushing. New code comes with tests that cover it.
- Every module (a file of `src/debussy`) keeps at least 90% of its lines covered. A pull request leaves each module that it adds or changes at 90% or more. Codecov reports the coverage, with that of the Spark tests, on each pull request; it does not fail it, so check the numbers before you merge. Cover behavior, not lines: do not exclude code from the measure (`# pragma: no cover`) to reach the number.

## Documentation

- Behaviour, keys or commands that change update their docs in the same pull request: the README, `docs/`, the examples' READMEs, and the wiki page (the maintainers publish wiki changes when the pull request merges).
- A decision that changes how Debussy is built, or reverses an earlier one, gets an ADR ([docs/adr/README.md](docs/adr/README.md)).
- A new term gets an entry in [GLOSSARY.md](GLOSSARY.md).
- Docs that must match the code of a release live in the repository; reference pages and guides live in the wiki ([ADR-0027](docs/adr/0027-documentation-versioned-docs-in-the-repo-reference-in-the-wiki.md)).
