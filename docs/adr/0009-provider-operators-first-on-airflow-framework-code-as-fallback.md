# ADR-0009: Provider operators first on Airflow, framework code as fallback

- **Status**: Superseded by [ADR-0041](0041-what-only-an-orchestrator-has-lives-with-it.md)
- **Date**: 2026-12-04

**Context.** An Airflow implementation can either use the official provider operators and hooks, or wrap Debussy's own Python in a `PythonOperator`. The second is easier but hides work from the Airflow UI, logs and connections.

**Decision.** On Airflow, implement actions with provider operators and hooks whenever possible. A generic `DebussyActionOperator` running framework code is a fallback, used with a warning when the provider package is missing or a setting forces it. The local orchestrator uses plain Python functions. In each provider package, only `airflow.py` imports Airflow, and the package lists it in its `AIRFLOW` declaration.

**Consequences.** Airflow users get native operators and connections. Every action may need two implementations (Airflow and local).

**Known gap (2026-12-22).** In the Google Cloud and Azure packages, `airflow_connection.py` also imports Airflow: it reads the Airflow connection for the local functions, apart from `airflow.py`, so that the credentials do not depend on the operators. Follow-up: move the Airflow code out of the provider packages.

**References.** [#71](https://github.com/debussy-labs/debussy/pull/71)-[#75](https://github.com/debussy-labs/debussy/pull/75).
