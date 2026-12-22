# ADR-0043: The package lives in `src/`

- **Status**: Accepted
- **Date**: 2026-12-22

**Context.** The package was in `debussy/`, at the root of the repository (the flat layout). Python puts the current directory first on the import path, so a command run from the root (`python -m pytest`, `python -c`) imported that folder even with another copy installed, or none. A file missing from the built package, such as a Spark job, or an entry point not declared, could pass every check and fail only for users. New providers are to be found through entry points, which exist only in an installed package.

**Decision.** The package is in `src/debussy/` (the [src layout](https://packaging.python.org/en/latest/discussions/src-layout-vs-flat-layout/)). `src/` is not a package: the import name stays `debussy`, and so does everything in the wheel. Tests, examples and tools stay at the root and use the installed package. Contributors install it in editable mode; the CI job "Minimal install" installs it as a user does, so what is missing from the wheel fails there.

**Consequences.** Nothing changes for users. Nothing runs from a clone without installing it first, and clones from before this change need the install again. Paths in the repository are one level longer; `git log --follow` and `git blame` still reach the history of a moved file. Editable installs still hide a file missing from the wheel, so only "Minimal install" and the release check see it.

**References.** [#197](https://github.com/debussy-labs/debussy/pull/197), [ADR-0003](0003-one-package-named-debussy-without-1-x-shims.md), [ADR-0019](0019-code-layout-rules-enforced-by-a-test.md); `tests/test_code_layout.py`.
