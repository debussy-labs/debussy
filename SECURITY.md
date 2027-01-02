# Security policy

## Supported versions

| Version | Security fixes |
| --- | --- |
| 2.x (from 2.0.0rc1) | yes, in the latest release |
| 1.x (`debussy_concert`) | no |

Before 2.0.0 is final, fixes ship in the next release candidate.

## Reporting a vulnerability

Please do not report security vulnerabilities in public issues, discussions or Discord.

Report them privately through GitHub: on the repository's **Security** tab, choose **Report a vulnerability** ([direct link](https://github.com/debussy-labs/debussy/security/advisories/new)). Include the Debussy version, what an attacker can do, and the steps or a pipeline that reproduces it (without real credentials).

The maintainers acknowledge a report within 7 days, keep you informed while they work on a fix, and publish a GitHub security advisory (with a CVE when it applies) once a fixed release is out. Reporters are credited unless they ask not to be.

## Protections on this repository

GitHub scans every push and pull request with CodeQL, blocks pushes that contain known credential formats (secret scanning with push protection), and Dependabot opens pull requests for dependencies with known vulnerabilities.

## How Debussy handles credentials

Debussy runs data pipelines with access to databases, warehouses and buckets, so most of its security depends on how credentials are kept. The design:

- **No secrets in pipeline or environment files.** YAML files name a connection (an Airflow connection id, `env:<VARIABLE>`, `file:<path>` or a secret of Google Cloud Secret Manager or AWS Secrets Manager, see `debussy.connections`); the credentials themselves stay where the orchestrator or the cloud keeps them.
- **Local runs** read `DEBUSSY__CONNECTION__<ID>` and `DEBUSSY__GCP__<ID>` variables, or Application Default Credentials.
- **On Airflow**, a secret becomes an Airflow connection only for the duration of the task (an `AIRFLOW_CONN_<ID>` variable of the task's own process); nothing is stored in Airflow.
- **Spark jobs** never call a secret manager. A task writes the connection to a temporary file, `{staging_bucket}/debussy/credentials/<pipeline>/<run>/<movement>/<token>.json`, the job reads it, and a task that runs whatever the outcome deletes it. `debussy env create` adds a lifecycle rule that deletes anything left under that prefix after one day, and `debussy env check` verifies it.

What this asks of you:

- Restrict the staging bucket to the identities that run pipelines: it holds those temporary files while jobs run.
- Give the service accounts and database users that Debussy uses only the access their pipelines need.
- Keep environment files with real names, `.debussy/` (local data and run summaries) and credential files out of version control.
- Treat pipeline YAML and dbt projects as code: they run queries and jobs with the pipeline's credentials, so review changes to them as you review code.
