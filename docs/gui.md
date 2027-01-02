# The desktop app

`debussy-gui` is a desktop app for people who do not want to write YAML or use a terminal. It creates a project and its pipelines with forms, shows what each pipeline does, and runs it on your machine ([ADR-0057](adr/0057-a-desktop-app-in-qt.md)).

It is an experiment in Debussy 2.0: any release may change it ([contract](contract.md)). The files that it writes are the ones of the `debussy` command, and are covered by the contract like them.

![A pipeline after a run](images/gui.png)

## Install and open it

It runs on Windows, macOS and Linux, and needs Python 3.11.5 or later. There is no server to start.

```bash
pip install "debussy[gui,nocloud]"
debussy-gui
```

`gui` is Qt, which takes about 250 MB. `nocloud` is DuckDB, to run with no cloud. Add the extras of your databases and clouds, as for the command. `debussy-gui <folder>` opens a project.

## What it does

**Home** has these steps too, with a mark on the ones that are done. To try Debussy with no database of your own, **Sample database** there creates a small shop in the project, with orders for each day from a month ago to a month from now, and sets the connection `sample` to it, now and each time that you open the project.

1. **New project** creates a project folder: on this machine with no cloud, or on Google Cloud, AWS or Azure. **Open project** opens one that exists, also one made with `debussy new project`.
2. **Connections** sets the connection to a database. The app keeps it in memory until you close it, and never writes it to a file ([ADR-0016](adr/0016-secrets-never-in-files-credentials-staged-per-run.md)). Each type of database proposes its port. For SQLite, it can create the file, empty or with sample data. It also finds the connections in the variables of the system, `DEBUSSY__CONNECTION__<ID>`.
3. **New pipeline** has a form for each type of pipeline that [`debussy new pipeline`](local.md#debussy-new-pipeline-id) writes:

| In the app | Type |
| --- | --- |
| Bring data in, from a database | `rdbms_ingestion` |
| Bring data in, from BigQuery | `bigquery_ingestion` |
| Transform it, with SQL | `sql_transformation` |
| Transform it, with a dbt project | `dbt_transformation` |
| Transform it, as a data vault | `data_vault` |
| Transform it, as a star schema | `dimensional_model` |
| Send data out, to a database | `reverse_etl_warehouse_to_rdbms` |
| Send data out, to files | `reverse_etl_warehouse_to_storage` |
| Create sample data | `synthetic_to_rdbms` |

   **Schedule** writes the cron expression from how often, the days and the time, or takes an expression that you write, and shows its next runs in UTC.

   What the form does not have, such as the tables to copy or the key of a table, is asked next, with what the source says as the proposal. **Accept this and the rest** takes the proposals for the questions that follow.
4. **The side bar** shows the project: its environment, each pipeline with its files, and the other files. A file opens in the editor of the app, and **Open in an editor** opens it in another one. The first time, it asks in which one: an editor that it finds on your machine, or another app. The arrow of the button changes the choice. The environment opens as a form, which changes the values and keeps the comments of `environment.yaml`, and **File** shows its text.
5. **A pipeline** has its actions next to its name. **Flow** draws it: a lane for each table, with its steps. **Validate** says what stops the pipeline from running on this machine, and **Run** runs it over the data of one day. When the pipeline cannot be read, **Problem** says why. When the environment is in a cloud, it asks if this run uses DuckDB and local folders in its place. The wheel and the buttons in its corner zoom and move over it, and **Fit** shows it all again. The steps change color as they run, and **Runs** has what each run did: see [See the runs of a pipeline](#see-the-runs-of-a-pipeline). A data vault and a star schema also have **Model**, the diagram of the tables that they write: hubs, links and satellites, or dimensions and facts. A click on a table marks its lines and opens its form, and a drag moves it, until the pipeline opens again. See [Change a model](#change-a-model). **Cancel** stops the run.
6. **Data** shows the tables of the warehouse, or of a connection, and the first 500 rows of a query. The ones of the warehouse are in groups: each [layer](../GLOSSARY.md) with its dataset, as the environment has them. Transient has no group, since it only has files. A click on a table writes its query, and two clicks run it. It only reads: a query is one `SELECT`, in a read-only session. SQL Server has no such session, so grant its user only `SELECT`. On BigQuery, which charges by the bytes that a query reads, one that reads more than 10 GB does not run. **Diagram** draws the tables of a connection, with their columns, their primary keys (PK) and the foreign keys (FK) that the database declares. It draws the tables of the warehouse too: a warehouse declares no key, so the keys and the lines are the ones of the data vaults and star schemas of the project, and the raw tables have none. Each layer has an area, and the marks over the diagram choose which ones to draw. It has 60 tables at most: write a part of their names in **Find a table** to draw some of them.

Each operation runs in a process of its own, so the window does not freeze.

**Theme**, at the right of the bar, shows the app with light or dark colors, or with the ones of the system, as it starts. The app keeps your choice.

## See the runs of a pipeline

![The runs of a pipeline](images/gui-runs.png)

The tab **Runs** of a pipeline has its runs on this machine, the newest first, also the ones of `debussy run` and the ones of before the app was open. The one that runs now shows as it goes. Each has:

- **Summary:** how long it took, the rows that it read and wrote, and a row for each table, with its steps. Loads, queries, copies and synthetic data count their rows. A step that does not, such as one on Spark or of dbt, has no number.
- **Timeline:** when each step began and ended, and the longest one.
- **Log:** the whole log, or only its warnings and errors. It finds a text, goes to the error, and saves a copy.

**Run again** runs the pipeline over the same data. When a run failed or was cancelled, **Continue** keeps what worked and runs the rest, in the same run, as `debussy run --resume` does. Both run in the cloud, or without it, as the first time.

The page reads the [files that each run leaves](local.md#the-local-home), and shows the newest 100 runs. A run from before Debussy kept the logs has no log. To forget a run, delete its two files.

## Change a pipeline in YAML

![A pipeline in YAML](images/gui-yaml.png)

The tab **YAML** of a pipeline has its text, and the list at the top has its other files, such as the table definitions. The files of the side bar and the tab **File** of the environment open in the same editor.

- **The words that fit** show as you write: the keys of that place, with what each one means, the values that Debussy knows, and the names of your connections. Ctrl+Space shows them too, and Enter or Tab writes the chosen one.
- **A mistake** has its line in red, with the reason below the text: what is not YAML, or a key that this type of pipeline does not have. **Validate** checks the rest.
- **Save** writes the file, and reads the pipeline again. Nothing is written before. When another program changed the file since you opened it, the app asks which text stays.
- **Undo**, **Redo** and **Find** work as in any editor. Your changes stay when you open another file, and the app asks before it closes with some of them not saved.

**Validate** and **Run** use the files, so they ask you to save first. A file that is not text, not in UTF-8 or too large only shows.

The query of **Data** is written in the same editor, which proposes the tables after `FROM` and `JOIN`, and the columns of the tables in the query.

## Change a model

The tab **Model** of a data vault and of a star schema also changes them, with no YAML to write:

- **A click on a table** opens its form at the right: its source, its keys, its columns and, in a star schema, the dimensions, the keys with no dimension (degenerate ones, such as the order of an item) and the links to follow. **Apply** draws the model again.
- **Add** has a new hub, link, satellite, reference table, dimension, fact or source. With no table chosen, the sources are at the right.
- **A line from the dot of a table to another one** relates them: two hubs get a link, a link gets one more hub, a fact gets a dimension, and a satellite gets a reference table for the column with its key.
- **Remove** takes a table out, with what has no meaning without it, and says what went out. Another name changes everywhere.
- **Undo** and **Redo** go over the changes, and **Save** writes them to the file of the pipeline.

The model is checked at each change, and one that Debussy cannot build stays out, with the reason. The YAML stays the source of truth: **Save** writes only what changed, and the comments, the order and the other keys stay. It refuses to write over a file that another program changed since the app read it. **Validate** and **Run** use the file, so they ask you to save first.

A column of a dimension or of a fact comes from `table.column`, from the first that is not null of several ones (`crm.name, sales.name`), or from SQL (`sales.price * sales.quantity`).

## What it does not do yet

- Change the type of the platform or of the warehouse, or add a section to the environment: edit `environment.yaml`.
- Change a pipeline of another type, or what a model has besides its tables, such as its schedule, with a form: use its YAML ([#289](https://github.com/debussy-labs/debussy/issues/289)).
- Show the files before they are written ([#288](https://github.com/debussy-labs/debussy/issues/288)).
- Create the buckets and the schemas of a cloud: use `debussy env create`.
- Installers that bring their own Python ([#293](https://github.com/debussy-labs/debussy/issues/293)).
- Schedules and production runs, which are the orchestrator's.

On Windows, **Cancel** stops the run at once: a query that was sent to a server may still end there.
