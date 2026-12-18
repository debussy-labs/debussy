<!-- Title: Conventional Commits, `type(scope): description`, e.g. `refactor(core): remove unused motif builder`. See CONTRIBUTING.md. -->

## What and why

<!-- What this pull request changes and why. Link the issue it closes (Closes #N) and any ADR it follows or adds. -->

## Changes

-

## Breaking changes

<!-- "None", or what users must change. Also in CHANGELOG.md under "Breaking changes", and in docs/migration.md when users must act. -->

None.

## Checklist

- [ ] `make check` passes locally (lock, ruff, pytest)
- [ ] Tests added or changed for this change
- [ ] Entry in `CHANGELOG.md` under "Unreleased"
- [ ] Docs updated where behaviour, keys or commands changed (README, `docs/`, examples, wiki page named below)
- [ ] Snapshot changes (`tests/characterization`, `tests/migrate`) are intended and explained below, or there are none
- [ ] A new pipeline type or flow has an example, and a case in the end-to-end matrix when it runs without a cloud
- [ ] Follows [CODING_STANDARDS.md](https://github.com/debussy-labs/debussy/blob/main/CODING_STANDARDS.md); a changed public name keeps a deprecated alias ([docs/contract.md](https://github.com/debussy-labs/debussy/blob/main/docs/contract.md))
- [ ] No credentials, real project or bucket names, hosts or customer data in code, tests, examples or this description

## How to test

<!-- Commands a reviewer can run, locally or on Airflow, or "CI covers it" and why. Say which real services, if any, you tested against. -->
