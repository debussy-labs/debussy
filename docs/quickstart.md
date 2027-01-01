# Quickstart

Run Debussy on your machine in a few minutes, with no cloud. You will ingest a table from a [SQLite](https://www.sqlite.org/) database into [DuckDB](https://duckdb.org/), with local folders as storage and [pandas](https://pandas.pydata.org/) as the processing engine, then send a summary back to SQLite with a reverse ETL.

**You need:** Python 3.11.5 or later, and git.

## 1. Install

```bash
git clone https://github.com/debussy-labs/debussy.git
cd debussy
python -m venv .venv && source .venv/bin/activate
pip install -e ".[nocloud]"
```

`nocloud` adds DuckDB. The repository gives you the examples; the package alone is `pip install "debussy[nocloud]"`.

**On Windows**, the commands of this page differ a little in PowerShell: see [the same steps in PowerShell](#the-same-steps-in-powershell).

## 2. Create a local environment

```bash
debussy init --set platform=none --no-input
```

This writes `environment.yaml`: where each data layer lives (folders under `.debussy/local/data/storage`) and the warehouse (`duckdb`). On a cloud, the same file names the platform (`gcp`, `aws` or `azure`) and the warehouse; pipelines do not change. See [Environment and data layers](https://github.com/debussy-labs/debussy/wiki/Environment-and-data-layers).

## 3. Create the sample source

```bash
mkdir -p .debussy/local/data/sources
python -c "import sqlite3, sys; sqlite3.connect(sys.argv[1]).executescript(open(sys.argv[2], encoding='utf-8').read())" \
  .debussy/local/data/sources/sakila.db examples/data_ingestion/sqlite_sakila_ingestion/sakila.sql
export SQLITE_SAKILA_CONNECTION='{"path": ".debussy/local/data/sources/sakila.db"}'
```

The pipeline reads its connection from that variable (`connection: env:SQLITE_SAKILA_CONNECTION`): credentials never go in pipeline files.

## 4. Look at the pipeline

Before running anything, `debussy plan` shows the tasks Debussy builds from the YAML. They are the same tasks, with the same ids and order, as in the Airflow DAG. Pick the view with `--format`:

```bash
PIPELINE=examples/data_ingestion/sqlite_sakila_ingestion/composition.yaml
debussy plan $PIPELINE --env environment.yaml                    # text (default): the tasks in run order, numbered
debussy plan $PIPELINE --env environment.yaml --format tree      # the movements, phrases and motifs as a tree
debussy plan $PIPELINE --env environment.yaml --format mermaid   # a graph for Mermaid (GitHub, VS Code, the wiki)
debussy plan $PIPELINE --env environment.yaml --format dot | dot -Tsvg -o plan.svg   # a graph for Graphviz
debussy plan $PIPELINE --env environment.yaml --format sql       # the queries that write tables from others in the warehouse, if it has any
debussy plan $PIPELINE --env environment.yaml --format json      # the whole plan as data, for scripts (also --json)
```

`--format tree` reads like the semantic model: one **movement** per table, made of **phrases**, made of **motifs**, each running one or more tasks. In brackets is what each task does, such as `warehouse.load`:

```text
Pipeline sqlite_sakila_ingestion: 8 tasks
└── DataIngestionMovement_film_actor (movement)
    ├── StartPhrase (phrase)
    │   └── StartMotif (motif)
    │       ├── 1. begin_dag  [debussy.begin]
    │       └── 2. log_input  [debussy.core.lifecycle.log_input]
    ├── CreateOrUpdateRawTablePhrase (phrase)
    │   └── CreateTableMotif (motif)
    │       ├── 3. create_empty_table  [warehouse.create_table]
    │       └── 4. update_table_resources  [warehouse.update_table]
    ├── IngestionSourceToRawVaultStoragePhrase (phrase)
    │   └── PandasExportRdbmsTableToStorageMotif (motif)
    │       ├── 5. begin_film_actor  [debussy.begin]
    │       └── 6. rdbms_to_raw_vault  [rdbms.to_storage]
    ├── RawVaultStorageLoadToDataWarehouseRawPhrase (phrase)
    │   └── 7. load_raw_vault_to_raw_table  [warehouse.load]
    └── EndPhrase (phrase)
        └── 8. EndMotif  [debussy.noop]
```

`--format mermaid` prints a flowchart that GitHub draws when you paste it in a `mermaid` code block. This is its output, drawn:

```mermaid
---
config:
  flowchart:
    wrappingWidth: 600
---
flowchart LR
  %% Pipeline sqlite_sakila_ingestion: 8 tasks
  subgraph g1["DataIngestionMovement_film_actor (movement)"]
    direction LR
    subgraph g2["StartPhrase (phrase)"]
      direction LR
      subgraph g3["StartMotif (motif)"]
        direction LR
        t1("1. begin_dag<br/>debussy.begin")
        t2("2. log_input<br/>debussy.core.lifecycle.log_input")
      end
    end
    subgraph g4["CreateOrUpdateRawTablePhrase (phrase)"]
      direction LR
      subgraph g5["CreateTableMotif (motif)"]
        direction LR
        t3("3. create_empty_table<br/>warehouse.create_table")
        t4("4. update_table_resources<br/>warehouse.update_table")
      end
    end
    subgraph g6["IngestionSourceToRawVaultStoragePhrase (phrase)"]
      direction LR
      subgraph g7["PandasExportRdbmsTableToStorageMotif (motif)"]
        direction LR
        t5("5. begin_film_actor<br/>debussy.begin")
        t6("6. rdbms_to_raw_vault<br/>rdbms.to_storage")
      end
    end
    subgraph g8["RawVaultStorageLoadToDataWarehouseRawPhrase (phrase)"]
      direction LR
      t7("7. load_raw_vault_to_raw_table<br/>warehouse.load")
    end
    subgraph g9["EndPhrase (phrase)"]
      direction LR
      t8("8. EndMotif<br/>debussy.noop")
    end
  end
  t1 --> t2
  t2 --> t3
  t3 --> t4
  t4 --> t5
  t5 --> t6
  t6 --> t7
  t7 --> t8
```

The `dot` format needs [Graphviz](https://graphviz.org/download/) installed (`dot -Tpng` for a PNG). The ids in the `text` and `json` views are the ones `debussy run --only` and `--from` take.

## 5. Run it

```bash
debussy validate $PIPELINE --env environment.yaml
debussy run      $PIPELINE --env environment.yaml --local \
  --logical-date 2006-02-15 --data-interval-end 2006-02-16
```

- `validate` checks that every task can run on this machine, without running anything.
- `run` runs the tasks in order. `--local` keeps storage and the DuckDB warehouse under `.debussy/local/`. The dates say which day to ingest: the pipeline extracts the rows of that window.

The last line says where the run summary is:

```text
sqlite_sakila_ingestion: success (8 success). Summary: .debussy/local/runs/sqlite_sakila_ingestion/<run id>.json
```

## 6. Check the result

```bash
python -c "import duckdb; print(duckdb.connect('.debussy/local/data/warehouse.duckdb').sql('FROM debussy_raw.sqlite_sakila_film_actor'))"
```

Each row has the source columns plus Debussy's metadata: the load window, the logical date, the ingestion time and a `_hash_key`. The Parquet files are in the raw vault, under `.debussy/local/data/storage/raw_vault/`.

## 7. Send data back: a reverse ETL

```bash
export DEBUSSY__CONNECTION__SQLITE_REVERSE_ETL='{"type": "sqlite", "path": ".debussy/local/data/sources/sakila.db"}'
debussy run examples/reverse_etl/duckdb_to_sqlite/composition.yaml --env environment.yaml --local --logical-date 2022-01-01
```

It counts the films per actor in DuckDB and writes the result to the table `films_per_actor` in `reverse_etl.db`, next to `sakila.db`.

## 8. Your own project

`debussy new` writes a project, and pipelines from the tables of a source. Here, the same sample database:

```bash
export DEBUSSY__CONNECTION__SAKILA="{\"type\": \"sqlite\", \"path\": \"$PWD/.debussy/local/data/sources/sakila.db\"}"
debussy new project ../shop --set platform=none --no-input
cd ../shop
debussy new pipeline sakila --source sakila --start-date 2006-02-15 --no-input
debussy run pipelines/sakila/composition.yaml --logical-date 2006-02-15 --data-interval-end 2006-02-16
```

Without `--no-input`, both ask what to write: the platform and the warehouse, then the tables and how to load each one. `pipelines/sakila/` has the pipeline and a table definition per table, with the types read from the source; `debussy schema check pipelines/sakila/composition.yaml` says later whether the source changed. See [A new project and its pipelines](local.md#a-new-project-and-its-pipelines).

## The same steps in PowerShell

On Windows, from the folder of the repository:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e ".[nocloud]"
debussy init --set platform=none --no-input
mkdir .debussy/local/data/sources
python -c "import sqlite3, sys; sqlite3.connect(sys.argv[1]).executescript(open(sys.argv[2], encoding='utf-8').read())" .debussy/local/data/sources/sakila.db examples/data_ingestion/sqlite_sakila_ingestion/sakila.sql
$env:SQLITE_SAKILA_CONNECTION = '{"path": ".debussy/local/data/sources/sakila.db"}'
$PIPELINE = "examples/data_ingestion/sqlite_sakila_ingestion/composition.yaml"
debussy validate $PIPELINE --env environment.yaml
debussy run $PIPELINE --env environment.yaml --local --logical-date 2006-02-15 --data-interval-end 2006-02-16
$env:DEBUSSY__CONNECTION__SQLITE_REVERSE_ETL = '{"type": "sqlite", "path": ".debussy/local/data/sources/sakila.db"}'
debussy run examples/reverse_etl/duckdb_to_sqlite/composition.yaml --env environment.yaml --local --logical-date 2022-01-01
```

If Windows refuses to run `Activate.ps1`, allow scripts in this terminal first: `Set-ExecutionPolicy -Scope Process RemoteSigned`. In a connection, write a path with `/`, since JSON reads `\` as an escape. Airflow and Spark on your own machine need [WSL 2](https://learn.microsoft.com/windows/wsl/).

## Next steps

- **More pipelines:** `debussy new pipeline` also writes a reverse ETL, or copy an example folder from [`examples/`](https://github.com/debussy-labs/debussy/tree/main/examples) and change the source and the query. The [User's Guide](https://github.com/debussy-labs/debussy/wiki/User's-Guide#composition-definition) lists every key.
- **Spark instead of pandas:** `composition_spark.yaml` in the same folder runs the extraction with Spark on this machine (`pip install -e ".[nocloud,spark]"` and Java 17 or 21).
- **A cloud:** `debussy init` without `--set` asks for the platform and the warehouse; `debussy env create` creates the buckets and datasets.
- **Airflow:** one `load_dags` file builds a DAG for every pipeline ([Deploying to Airflow](https://github.com/debussy-labs/debussy/wiki/User's-Guide#deploying-to-airflow)).
- **More options:** [local runs](local.md) covers credentials, partial reprocessing (`--only`, `--from`, `--resume`) and what runs only on Airflow.
- **Questions:** [Discord](https://discord.gg/etUmCjHMSt) or [GitHub issues](https://github.com/debussy-labs/debussy/issues).
