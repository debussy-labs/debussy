# Testing Debussy

How Debussy is tested: what CI runs on every pull request, and how to test a branch by hand, locally with the `debussy` command and on Airflow standalone, before a release. For contributing in general, see the wiki's [Contributing Guide](https://github.com/debussy-labs/debussy/wiki/Contributing-Guide).

## 1. What CI runs

Every pull request runs `.github/workflows/ci.yml`. Its jobs are:

| Job | What it checks |
| --- | --- |
| Lint | `ruff check` and `ruff format --check` (rules in `pyproject.toml`, including the `D`, `S` and `PT` rules), and `uv lock --check` (`uv.lock` matches `pyproject.toml`) |
| Test (Python 3.11 to 3.14, Airflow 3.4) | The whole test suite, with the newest dependencies the pins allow |
| Test from uv.lock | The test suite with the locked dependencies (`uv sync --locked`) and the `airflow-tests` group, the SQLite provider that some Airflow tests need; on Python 3.14 it measures the coverage and uploads it to [Codecov](https://app.codecov.io/gh/debussy-labs/debussy), which reports it on each pull request without failing it |
| Test Spark jobs | The tests of the Spark jobs (`tests/engine_spark`) on a local Spark session, with their coverage; the other test jobs skip them |
| Core without Airflow | The core and the local orchestrator import and run without Airflow installed |
| Minimal install | `debussy[nocloud]` alone, built and installed as a user does (the other jobs install it in editable mode), with no cloud SDK and no Airflow: `debussy validate` and `debussy run` of the no-cloud examples |
| No cloud, end to end (3 shards) | The SQLite and DuckDB cases of the end-to-end script (section 5), locally and on Airflow, with pandas and Spark |
| Agent plugin | `claude plugin validate --strict` on the marketplace and the plugin (`plugins/debussy`). The test suite checks the commands its skill names, and runs them from SQLite to DuckDB (`tests/test_agent_plugin.py`) |
| Types (ty, not blocking) | `ty check debussy`; its diagnostics do not fail the build yet |
| Lint and test | Passes when every blocking job above passed: one check that sums them up |

`audit.yml` audits the locked dependencies for known vulnerabilities when a pull request or a push to `main` changes them, and every week; GitHub's CodeQL scans every pull request.

No CI job reaches a cloud or a database server: tests use fakes, SQLite and DuckDB, and the end-to-end cases that need BigQuery, the Actian Data Platform or Ingres run only by hand (section 5).

### Running them locally

From the repository, in a virtual environment:

```bash
uv venv && source .venv/bin/activate
uv pip install -e ".[nocloud]" --group dev
ruff check . && ruff format --check .
pytest -q
```

`make check` runs the same checks, with the coverage of the tests you have the extras for (`pytest --cov`).

`make install` runs the same install. Install the extras of what you change too, such as `airflow-gcp`, `spark` or `aws`: tests of a missing extra are skipped. The snapshots of the example DAGs (`tests/characterization`) and the `debussy migrate` golden files (`tests/migrate`) are regenerated with `DEBUSSY_UPDATE_SNAPSHOTS=1 pytest tests/characterization tests/migrate`; review their diff before committing it.

## 2. Setting up manual tests

The manual tests use one folder for everything they write, kept out of commits (`.debussy/` is in `.gitignore`):

```
$REPO/.debussy/
├── airflow/      AIRFLOW_HOME: airflow.cfg, airflow.db, logs, dags/
├── local/        the local home (DEBUSSY__LOCAL__HOME): what local runs read and write
│   ├── data/
│   │   ├── sources/     sakila.db: the SQLite source, and the reverse ETL destination (reverse_etl.db next to it)
│   │   ├── storage/     the folder that stands in for cloud storage
│   │   └── warehouse.duckdb
│   └── runs/        the JSON summary of each `debussy run`
└── pipelines/    a copy of the branch's examples/, plus pipelines of your own (tests/)
```

`pipelines/` is shared by both orchestrators on purpose: the same pipeline files must run on both.

### 2.1 Every shell

Start from a clean slate: a variable left from an earlier test changes what runs without saying so (`DEBUSSY__NOCLOUD__WAREHOUSE` forces DuckDB, `AIRFLOW_HOME` picks another Airflow). List the names (values may hold credentials), then unset them, keeping the cloud credentials (`DEBUSSY__GCP__*`, `DEBUSSY__AWS__*`, `DEBUSSY__AZURE__*`):

```bash
env | cut -d= -f1 | grep -iE 'debussy|airflow|sqlite_sakila' | sort
for v in $(env | cut -d= -f1 | grep -iE 'debussy|airflow|sqlite_sakila' | grep -vE '^DEBUSSY__(GCP|AWS|AZURE)__'); do unset "$v"; done
```

Then set what the tests use. `ENV_FILE` is your environment file for a cloud (write one with `debussy init`); `DEBUSSY__GCP__<CONNECTION_ID>` holds the credentials of its `connection_id` for local runs (or use `gcloud auth application-default login`):

```bash
export REPO=~/path/to/debussy
export D=$REPO/.debussy
export ENV_FILE=~/path/to/environment.yaml
export VENV_LOCAL=$REPO/.venvs/debussy
export VENV_AIRFLOW=$REPO/.venvs/debussy-airflow
export DEBUSSY__GCP__GOOGLE_CLOUD_DEBUSSY='{"key_path": "/path/to/service-account.json", "project": "my-gcp-project"}'
export DEBUSSY__LOCAL__HOME=$D/local
export SQLITE_SAKILA_CONNECTION="{\"path\": \"$D/local/data/sources/sakila.db\"}"
export DEBUSSY__CONNECTION__SQLITE_REVERSE_ETL="{\"type\": \"sqlite\", \"path\": \"$D/local/data/sources/sakila.db\"}"
cd "$REPO"
```

### 2.2 For each branch

Two virtual environments, one for local runs and one for Airflow, created once (`--clear` starts over):

```bash
uv venv --python 3.14 --prompt debussy --clear "$VENV_LOCAL"
uv venv --python 3.14 --prompt debussy-airflow --clear "$VENV_AIRFLOW"
```

Then, for every branch: install it in both (extras can change between branches), copy the examples, and start from a fresh source and an empty warehouse. `rsync --delete` makes `pipelines/examples` mirror the repository, so keep your own pipelines in `pipelines/tests`.

```bash
git fetch origin && git checkout <branch> && git pull
uv pip install --python "$VENV_LOCAL/bin/python" -e ".[gcp,nocloud,spark,synthetic]"
uv pip install --python "$VENV_AIRFLOW/bin/python" -e ".[airflow-gcp,nocloud,spark,synthetic]" apache-airflow-providers-sqlite
mkdir -p "$D/pipelines/tests" "$D/local/data/sources"
rsync -a --delete examples/ "$D/pipelines/examples/"
rm -rf "$D/local/data/storage" "$D/local/data/warehouse.duckdb" "$D/local/data/sources/sakila.db" "$D/local/data/sources/reverse_etl.db"
python3 -c "import sqlite3,sys; sqlite3.connect(sys.argv[1]).executescript(open(sys.argv[2]).read())" "$D/local/data/sources/sakila.db" examples/data_ingestion/sqlite_sakila_ingestion/sakila.sql
```

The Spark engine needs Java 17 or 21 (`java -version`). If a branch changes the environment format, an old file fails with a message that prints it in the new format.

The example YAML files name their table schemas with `${DEBUSSY__PIPELINE_FOLDER}`, the folder of the YAML itself, so they run from `$D/pipelines` with no other setting.

## 3. Local runs (the `debussy` venv)

```bash
source "$VENV_LOCAL/bin/activate"
P=$D/pipelines/examples
```

### 3.1 No cloud: SQLite and DuckDB

The ingestion reads SQLite, writes Parquet under `local/data/storage` and loads DuckDB; the query should print 5 rows:

```bash
debussy run "$P/data_ingestion/sqlite_sakila_ingestion/composition.yaml" --local --env "$P/environment.yaml" --logical-date 2006-02-15 --data-interval-end 2006-02-16
python -c "import duckdb,sys; print(duckdb.connect(sys.argv[1]).sql('FROM debussy_raw.sqlite_sakila_film_actor'))" "$D/local/data/warehouse.duckdb"
```

The reverse ETL queries DuckDB, exports Parquet and writes `reverse_etl.films_per_actor` (the file `reverse_etl.db` next to `sakila.db`), one row per actor:

```bash
debussy run "$P/reverse_etl/duckdb_to_sqlite/composition.yaml" --local --env "$P/environment.yaml" --logical-date 2022-01-01
python -c "import sqlite3,sys; print(sqlite3.connect(sys.argv[1]).execute('SELECT * FROM films_per_actor').fetchall())" "$D/local/data/sources/reverse_etl.db"
```

`--local` wins over the environment, so the example environment (with placeholder cloud names) works for these runs. `composition_spark.yaml` and `duckdb_to_sqlite_spark` run the same flows with the Spark engine.

### 3.2 A cloud warehouse (BigQuery)

```bash
debussy run "$P/data_ingestion/sqlite_sakila_ingestion/composition.yaml" --env "$ENV_FILE" --logical-date 2006-02-15 --data-interval-end 2006-02-16
bq query --use_legacy_sql=false 'SELECT * FROM `my-gcp-project.debussy_raw.sqlite_sakila_film_actor`'
debussy run "$P/reverse_etl/bigquery_to_sqlite/composition.yaml" --env "$ENV_FILE" --logical-date 2022-01-01
```

Expected: 5 rows with `_hash_key` filled and typed timestamps, then one row per actor in `reverse_etl.db`. Run summaries go to `$D/local/runs/<pipeline>/`; `debussy run --resume <summary>` reruns what failed.

## 4. Airflow standalone (the `debussy-airflow` venv)

### 4.1 Once

A DAGs folder that reads only the pipelines you name, through `DEBUSSY_TEST_PIPELINES` (folders relative to the DAGs folder) and `DEBUSSY_TEST_ENV` (the environment file):

```bash
source "$VENV_AIRFLOW/bin/activate"
export AIRFLOW_HOME=$D/airflow AIRFLOW__CORE__LOAD_EXAMPLES=False
mkdir -p "$AIRFLOW_HOME/dags"
ln -sfn "$D/pipelines/examples" "$AIRFLOW_HOME/dags/examples"
ln -sfn "$D/pipelines/tests" "$AIRFLOW_HOME/dags/tests"
printf 'examples/\ntests/\n' > "$AIRFLOW_HOME/dags/.airflowignore"
printf '%s\n' 'import os' '' 'from debussy.orchestrator.airflow import load_dags' '' 'for folder in os.environ["DEBUSSY_TEST_PIPELINES"].split(":"):' '    load_dags(globals(), pipelines_dir=folder, environment_file=os.environ["DEBUSSY_TEST_ENV"])' > "$AIRFLOW_HOME/dags/debussy_tests.py"
airflow db migrate
```

The `.airflowignore` keeps Airflow from parsing `examples/dags.py`, which loads every example. Keep `debussy_tests.py` the only loader in the DAGs folder: two loaders of the same pipelines make Airflow drop the duplicates (`AirflowDagDuplicatedIdException`).

### 4.2 Every Airflow shell

Section 2.1's variables, plus the Airflow ones. The Google connection sets `use_legacy_sql: false`, which the Google provider reads from the connection (without it, every BigQuery task warns):

```bash
source "$VENV_AIRFLOW/bin/activate"
export AIRFLOW_HOME=$D/airflow AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW_CONN_GOOGLE_CLOUD_DEBUSSY='{"conn_type": "google_cloud_platform", "extra": {"project": "my-gcp-project", "key_path": "/path/to/service-account.json", "use_legacy_sql": false}}'
export AIRFLOW_CONN_SQLITE_REVERSE_ETL="{\"conn_type\": \"sqlite\", \"host\": \"$D/local/data/sources/sakila.db\"}"
```

### 4.3 A cloud warehouse

A manual run covers the day before its date, so `2006-02-16` loads the window from 2006-02-15:

```bash
export DEBUSSY_TEST_ENV=$ENV_FILE
export DEBUSSY_TEST_PIPELINES=examples/data_ingestion/sqlite_sakila_ingestion:examples/reverse_etl/bigquery_to_sqlite
airflow dags reserialize && airflow dags list-import-errors
airflow dags test sqlite_sakila_ingestion 2006-02-16
airflow dags test reverse_etl_bigquery_to_sqlite 2022-01-01
```

### 4.4 No cloud

An environment whose buckets are local folders, written with `debussy init` from the local venv, and DuckDB as the warehouse:

```bash
"$VENV_LOCAL/bin/debussy" init "$D/pipelines/tests/environment-duckdb.yaml" --force --no-input --set platform=none --set base="$D/local/data/storage"
export DEBUSSY__NOCLOUD__WAREHOUSE=$D/local/data/warehouse.duckdb
export DEBUSSY_TEST_ENV=$D/pipelines/tests/environment-duckdb.yaml
export DEBUSSY_TEST_PIPELINES=examples/data_ingestion/sqlite_sakila_ingestion:examples/reverse_etl/duckdb_to_sqlite
airflow dags reserialize && airflow dags test sqlite_sakila_ingestion 2006-02-16
airflow dags test reverse_etl_duckdb_to_sqlite 2022-01-01
```

DuckDB takes one writer at a time: don't run local and Airflow tests on the same file at once.

### 4.5 With the scheduler and the UI

`dags test` runs a DAG in your shell. To run the pipelines as Airflow schedules them, start `airflow standalone` in a shell with 4.2 and the `DEBUSSY_TEST_*` variables of 4.3 or 4.4 set (the scheduler and its tasks inherit them). Open http://localhost:8080 (user `admin`, the password is printed at start and kept in `$AIRFLOW_HOME/simple_auth_manager_passwords.json.generated`), unpause `sqlite_sakila_ingestion` (it has `catchup` and an end date, so its runs start by themselves), then unpause and trigger the reverse ETL. Each task's **Logs** tab shows what it did, and its **Docs** tab what it runs and where.

## 5. The end-to-end script

`tests/e2e/matrix.py` runs the ingestion and the reverse ETL for every combination of source (`sqlite`, `ingres`), warehouse (`duckdb`, `bigquery`, `actian`), engine (`pandas`, `spark`) and orchestrator (`local`, `airflow`), and checks the results: each raw table has the source's rows with a `_hash_key`, every case of a source got the same hash keys, and the reverse ETL destination has one row per actor after two runs for the same date. It runs the retail examples in a row on each warehouse and orchestrator (two days of synthetic data and their ingestion, then the star schema, twice, and the sales by month) and compares the sales with the source, and the data vault example and its star schema on DuckDB, from sample raw rows. It also runs the synthetic data example twice for the same day, on each orchestrator, and checks its rows and foreign keys, and that both orchestrators wrote the same rows. Each case runs its example from `examples/`, renamed so it loads its own table; SQLite and DuckDB use their own files under `$D/e2e`.

Its settings live outside the repository, in `~/.debussy-e2e.toml`: the folders of section 2, and one table per source or warehouse to run (a missing one is skipped, so the warehouses that cost money run only when listed). They hold variable names, never values: the script checks that each variable is set, and passes your environment on to the runs. The module's docstring documents every key.

```bash
printf '%s\n' "home = \"$D\"" "venv_local = \"$VENV_LOCAL\"" "venv_airflow = \"$VENV_AIRFLOW\"" "" "[warehouses.duckdb]" "" "[warehouses.bigquery]" "env = \"$ENV_FILE\"" "airflow_connections = [\"GOOGLE_CLOUD_DEBUSSY\"]" > ~/.debussy-e2e.toml
python tests/e2e/matrix.py --list
python tests/e2e/matrix.py --only warehouse=duckdb,orchestrator=local
python tests/e2e/matrix.py --only warehouse=duckdb --setup-airflow
python tests/e2e/matrix.py
python tests/e2e/matrix.py --rerun-failed
```

- `--list` shows each case and why it would be skipped (a variable not set, no Java, a warehouse missing from the settings).
- `--only key=value,...` selects cases; `--dry-run` writes each case's commands to its log without running them.
- `--setup-airflow` does section 4.1 in `$D/airflow`, keeping a loader that is already there; `--strict` fails the run on a case skipped for any reason other than being left out of the settings. CI runs the DuckDB cases this way.
- Each case prints one line (PASS, FAIL or SKIP with the reason), named `e2e_<orchestrator>_<engine>_<flow>_<from>_<to>`, and keeps a log in `$D/e2e/runs/<timestamp>/`.

## 6. Before a release

- The plugin's `version` in `plugins/debussy/.claude-plugin/plugin.json` is the release's, as a semantic version (`2.0.0-rc.3` for `2.0.0rc3`; a test compares them). `release.yml` tags it `debussy--v<version>`, and moves the branch `plugin-release` to a final version.
- CI is green on the release commit, and `uv build` produces a wheel with the Spark job files (`debussy/engine/spark/*.py`).
- The end-to-end script passes for every warehouse you can reach.
- The built wheel installs and runs in a clean virtual environment on the lowest supported Python (3.11), outside the repository. From the repository root:

  ```bash
  rm -rf dist && uv build
  R="$PWD"
  cd "$(mktemp -d)"
  uv venv -q --python 3.11
  uv pip install -q --python .venv/bin/python "debussy[nocloud] @ file://$(ls "$R"/dist/debussy-*.whl)"
  .venv/bin/debussy -v
  cp -r "$R/examples" examples
  python3 -c "import sqlite3,sys; sqlite3.connect(sys.argv[1]).executescript(open(sys.argv[2]).read())" sakila.db examples/data_ingestion/sqlite_sakila_ingestion/sakila.sql
  export SQLITE_SAKILA_CONNECTION="{\"path\": \"$PWD/sakila.db\"}"
  cd examples
  ../.venv/bin/debussy run data_ingestion/sqlite_sakila_ingestion/composition.yaml --local --env environment.yaml --logical-date 2006-02-15 --data-interval-end 2006-02-16
  ```

  `debussy -v` prints the version being released, and the run ends with `success (8 success)`.
- Every flow (ingestion, reverse ETL) runs against every supported database: MySQL, PostgreSQL, SQL Server, SQLite and Ingres, locally and on Airflow.
- The Spark runners that need a cloud (`dataproc`, `dataproc_serverless`) run once for real, with a source the cluster can reach.
- The DAGs build: `airflow dags list-import-errors` is empty.
- A copy of the environment without `warehouse` makes a local run use the local home with one warning, and makes the Airflow DAGs fail to build with a message listing the warehouses.
