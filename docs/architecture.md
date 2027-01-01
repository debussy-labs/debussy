# Architecture

How Debussy is organized and how a pipeline is built and run, in ten diagrams. Each section links the [Architecture Decision Records](adr/README.md) that explain why. The diagrams describe Debussy at the version of this file: a pull request that changes what they show updates them too.

For a shorter overview, see the [README](../README.md#how-it-works); for where to add a new provider, engine or pipeline type, see the wiki's [Contributing Guide](https://github.com/debussy-labs/debussy/wiki/Contributing-Guide).

Contents:

1. [Packages and dependencies](#1-packages-and-dependencies)
2. [Semantic model and task contract](#2-semantic-model-and-task-contract)
3. [Environment configuration](#3-environment-configuration)
4. [Running a pipeline locally](#4-running-a-pipeline-locally)
5. [Building a pipeline on Airflow](#5-building-a-pipeline-on-airflow)
6. [Provider registry](#6-provider-registry)
7. [A data ingestion movement](#7-a-data-ingestion-movement)
8. [A reverse ETL movement](#8-a-reverse-etl-movement)
9. [A task in a local run](#9-a-task-in-a-local-run)

## 1. Packages and dependencies

The top-level packages of `debussy` follow the Acyclic Dependencies Principle: imports go in one direction and never form a cycle, so a change in a package can reach only the ones above it. A change in a provider, for example, reaches only the Airflow integrations, while one in `core` can reach every package above it, which is why `core` names no provider, engine or orchestrator ([ADR-0042](adr/0042-components-depend-in-one-direction-through-a-registry.md)).

```mermaid
%%{init: {"flowchart": {"curve": "linear", "wrappingWidth": 340}}}%%
flowchart TB
  subgraph interface
    cli["<b>cli</b><br/>new, schema, init, env, plan, validate, run, migrate"]
    gui["<b>gui</b><br/>the desktop app, an experiment"]
  end
  application["<b>application</b><br/>the use cases that every interface calls"]
  subgraph orchestrator
    integrations["<b>airflow.integrations</b><br/>clouds, sftp, rdbms"]
    airflow["<b>airflow</b><br/>DAGs, tasks, operators"]
    local["<b>local</b><br/>in-process runs"]
  end
  pipeline["<b>pipeline</b><br/>ingestion, transformation, reverse ETL, synthetic data"]
  provider["<b>provider</b><br/>clouds, platforms, databases"]
  engine["<b>engine</b><br/>pandas, dbt, Spark, synthetic data"]
  connections["<b>connections</b><br/>settings and secrets of a connection"]
  routing["<b>routing</b><br/>picks the provider of each request"]
  core["<b>core</b><br/>config, model, contracts"]
  registry["<b>registry</b><br/>names the installed packages"]
  pipeline --> engine & connections & routing
  engine --> connections --> routing --> core --> registry
  cli --> application --> local
  integrations --> provider
  engine --> routing
  integrations --> airflow --> local --> engine
  provider --> engine & connections & routing

  classDef loaded stroke-dasharray: 5 4
  class integrations,pipeline,provider,engine loaded
  style interface fill:transparent,stroke:#8b949e
  style orchestrator fill:transparent,stroke:#8b949e
```

How to read it:

- **An arrow** goes from the package that imports to the one it imports. From top to bottom, each package imports only the ones below it.
- **A dashed border** marks what `registry` names. It is loaded by name at run time, not imported, so the imports have no arrow from `registry` back up.
- **Left out:** the imports of `core` and `registry`, which most packages have, and those of `interface`, `application` and `orchestrator` that a longer path already implies.

Three decisions keep the graph free of cycles:

- **Packages are found through a registry.** The providers, engines, pipeline types and orchestrators are entry points, and `debussy.registry` reads them and imports none. The packages below read what the ones above declare without importing them ([Provider registry](#6-provider-registry), [ADR-0042](adr/0042-components-depend-in-one-direction-through-a-registry.md), [ADR-0044](adr/0044-packages-are-found-through-entry-points.md)).
- **What only an orchestrator has lives with it.** The Airflow operators, hooks and connections of each provider are in `orchestrator/airflow/integrations/`, and a provider imports no orchestrator. When a provider needs a credential inside a task, it asks `debussy.connections.orchestrated`, which finds the orchestrator that runs the task and loads its reader by name. A new orchestrator adds one package and changes no provider ([ADR-0041](adr/0041-what-only-an-orchestrator-has-lives-with-it.md)).
- **Interfaces share the use cases, not each other.** What Debussy does for a user is in `application/`, which returns data and never prints or asks. Each interface is a package of `interface/`: `cli/` has the arguments, the questions, the text and the exit codes, and `gui/` the forms and the windows of the [desktop app](gui.md). Another one goes next to them and calls the same use cases ([ADR-0055](adr/0055-interfaces-share-a-layer-of-use-cases.md)).

Tests enforce it: `tests/test_dependencies.py` fails on a cycle, between modules or between top-level packages, and on an import of a package above, even inside a function. `tests/test_provider_registry.py` fails when the core, a router, an engine, a pipeline, a use case, the CLI or an orchestrator imports a provider package, except in the Airflow integrations, when the core, a router, an engine or an orchestrator names one, and when anything but `orchestrator/airflow/` imports Airflow. `tests/test_application.py` fails when a use case prints, asks or names an option.

## 2. Semantic model and task contract

A composition builds movements, a movement chains phrases, a phrase chains motifs. Each motif describes its work as immutable `TaskSpec`s, and the orchestrator's workflow service turns them into tasks ([ADR-0006](adr/0006-a-semantic-model-composition-movement-phrase-motif.md), [ADR-0008](adr/0008-motifs-emit-named-actions-orchestrators-implement-them.md)).

```mermaid
classDiagram
  direction LR
  class PComposition {
    <<Protocol>>
    +config
    +workflow_service
    +play(movement_builder) PWorkflowDag or list
    +multi_play(movement_builder) list~PWorkflowDag~
    +build(movement_builder) PWorkflowDag
    +build_multi_dag(movement_builder) list~PWorkflowDag~
  }
  class CompositionBase {
    +auto_play()
  }
  class PMovement {
    <<Protocol>>
    +name
    +phrases
    +play(workflow_dag) PMovementGroup
    +build(workflow_dag) PMovementGroup
  }
  class MovementBase
  class PPhrase {
    <<Protocol>>
    +motifs
    +play(workflow_dag, movement_group) PPhraseGroup
    +build(workflow_dag, movement_group) PPhraseGroup
  }
  class PhraseBase {
    +add_motif(motif)
  }
  class PMotif {
    <<Protocol>>
    +name
    +play(workflow_dag, phrase_group) PMotifGroup
    +build(workflow_dag, phrase_group) PMotifGroup
  }
  class MotifBase
  class PTaskMotif {
    <<Protocol>>
    +name
    +tasks() Sequence~TaskSpec~
  }
  class TaskSpec {
    <<frozen dataclass>>
    +name
    +action
    +params
    +templated
    +requires
    +retries
    +always_run
    +render_params(context) dict
  }
  class PWorkflowService {
    <<Protocol>>
    +workflow_dag(dag_id, pipeline)
    +movement_group(group_id, workflow_dag)
    +phrase_group(group_id, workflow_dag, movement_group)
    +motif_group(group_id, workflow_dag, phrase_group)
    +chain_tasks(tasks)
    +build_tasks(group_id, specs, workflow_dag, phrase_group, grouped)
  }
  class AirflowService
  class LocalWorkflowService
  class ActionRegistry~Implementation~ {
    +register(name, implementation)
    +resolve(name)
    +resolve_spec(spec)
    +names()
  }
  PComposition <|.. CompositionBase
  PMovement <|.. MovementBase
  PPhrase <|.. PhraseBase
  PMotif <|.. MotifBase
  CompositionBase ..> PMovement : builds with movement_builder
  MovementBase o-- PPhrase : phrases
  PhraseBase o-- PMotif : motifs
  PTaskMotif ..> TaskSpec : tasks()
  MotifBase ..> PTaskMotif : calls tasks()
  MotifBase ..> PWorkflowService : build_tasks(specs)
  PWorkflowService <|.. AirflowService
  PWorkflowService <|.. LocalWorkflowService
  ActionRegistry ..> TaskSpec : resolve_spec
  note for PWorkflowService "Bound once per pipeline by build_workflow ([ADR-0031](adr/0031-dependency-injection-through-a-process-wide-inject-container.md))"
```

`PTaskMotif` is a protocol of its own (`core/contracts/tasks/spec.py`), not a subtype of `PMotif`; `MotifBase.build` calls `tasks()` and hands the specs to the workflow service. On a composition, `play` builds what `pipeline.split_by_movement` asks: one workflow (`build`), or one per movement (`multi_play`, an alias of `build_multi_dag`, ids `<pipeline id>.<movement name>`). On movements, phrases and motifs, `play` is still an alias of `build` ([ADR-0034](adr/0034-play-is-the-models-public-verb-one-workflow-per-movement-on-request.md)).

## 3. Environment configuration

One environment file describes one data platform: the five TRACER layers, the platform's cloud, other clouds, the warehouse and the engines ([ADR-0014](adr/0014-an-opinionated-layer-model-tracer.md), [ADR-0015](adr/0015-the-environment-file-is-the-platform.md)).

```mermaid
classDiagram
  direction LR
  class ConfigEnvironment {
    <<dataclass>>
    +name str
    +layers Layers
    +platform Provider
    +providers dict~str, Provider~
    +warehouse Warehouse
    +engines dict~str, Engine~
    +variables() dict
    +storage_uri(value) str
    +engine(name) EngineSettings
    +load_from_file(file_path)
    +load_from_dict(env_config, source)
  }
  class Layers {
    <<dataclass>>
  }
  class TransientLayer {
    +landing_bucket
  }
  class RawLayer {
    +raw_vault_bucket
    +raw_dataset
  }
  class CleanLayer {
    +trusted_dataset
  }
  class EnhancedLayer {
    +refined_dataset
  }
  class ReverseEtlLayer {
    +reverse_etl_dataset
    +temp_dataset
    +reverse_etl_bucket
  }
  class Provider {
    <<dataclass>>
    +type
    +connection_id
    +project
    +region
    +zone
    +options
  }
  class Warehouse {
    <<dataclass>>
    +type
    +connection_id
    +catalog
  }
  class Engine {
    <<dataclass>>
    +runner
    +staging_bucket
    +artifact_bucket
    +options
  }
  class EngineSettings {
    +runner
    +project
    +region
    +zone
    +connection_id
    +staging_bucket
    +artifact_bucket
    +options
  }
  ConfigEnvironment *-- Layers
  Layers *-- TransientLayer : transient
  Layers *-- RawLayer : raw
  Layers *-- CleanLayer : clean
  Layers *-- EnhancedLayer : enhanced
  Layers *-- ReverseEtlLayer : reverse_etl
  ConfigEnvironment o-- Provider : platform, providers
  ConfigEnvironment o-- Warehouse : warehouse
  ConfigEnvironment o-- Engine : engines
  ConfigEnvironment ..> EngineSettings : engine(name)
  note for ConfigEnvironment "Values are exported as DEBUSSY__* variables ([ADR-0032](adr/0032-environment-values-are-exported-as-debussy-variables.md))"
```

The Clean layer's key is `trusted_dataset` and the Enhanced layer's key is `refined_dataset` (table in [ADR-0014](adr/0014-an-opinionated-layer-model-tracer.md)). `EngineSettings` merges an engine's entry with the platform's project, region and connection.

## 4. Running a pipeline locally

The same model produces a local `Plan` or an Airflow DAG; only the workflow service and the action registry change ([ADR-0008](adr/0008-motifs-emit-named-actions-orchestrators-implement-them.md), [ADR-0010](adr/0010-a-local-orchestrator-and-a-cli-without-a-scheduler.md)).

```mermaid
sequenceDiagram
  autonumber
  participant CLI as debussy run
  participant APP as application.runs
  participant BW as build_workflow
  participant COMP as Composition
  participant MODEL as Movement, Phrase, Motif
  participant LS as LocalWorkflowService
  participant RP as run_plan
  participant REG as Local ActionRegistry
  CLI->>APP: run(RunRequest)
  APP->>BW: config, composition class, LocalWorkflowService
  BW->>BW: bind config and workflow service
  BW->>COMP: auto_play()
  COMP->>MODEL: play(movement_builder): build, or one workflow per movement
  MODEL->>LS: movement_group, phrase_group, motif_group, chain_tasks
  MODEL->>LS: build_tasks(specs)
  LS-->>APP: Plan
  APP->>RP: run_plan(plan, context, select, previous)
  loop each task, in topological order
    RP->>REG: resolve_spec(spec)
    REG-->>RP: implementation
    RP->>RP: render params, call, retry on failure
  end
  RP-->>APP: RunResult
  APP-->>CLI: RunOutcome, one per workflow
```

## 5. Building a pipeline on Airflow

```mermaid
sequenceDiagram
  autonumber
  participant DAG as DAG file
  participant LD as load_dags
  participant BW as build_workflow
  participant COMP as Composition
  participant MODEL as Movement, Phrase, Motif
  participant AS as AirflowService
  participant BT as build_task
  participant REG as Airflow ActionRegistry
  DAG->>LD: globals(), pipelines folder, environment file
  loop each pipeline in the folder
    LD->>BW: config, composition class, AirflowService
    BW->>COMP: auto_play()
    COMP->>MODEL: play(movement_builder): build, or one workflow per movement
    MODEL->>AS: build_tasks(specs)
    AS->>BT: build_task(spec, dag, task_group)
    BT->>BT: check_capabilities(spec)
    BT->>REG: resolve(spec.action)
    REG-->>BT: operator factory (provider operator, or DebussyActionOperator fallback)
    BT-->>AS: Airflow operator
    AS-->>LD: Airflow DAG
  end
  LD-->>DAG: DAGs added to globals()
```

When an action is a Python callable instead of a name, `build_task` wraps it in a `PythonOperator`. [ADR-0041](adr/0041-what-only-an-orchestrator-has-lives-with-it.md) explains when the fallback operator is used.

### Which operator a task gets

`build_task` turns each `TaskSpec` into one operator. A callable becomes a `PythonOperator`; a named action gets the operator its factory builds: the provider's own operator when the provider package is installed, else `DebussyActionOperator`, which runs the action's local implementation inside the task ([ADR-0041](adr/0041-what-only-an-orchestrator-has-lives-with-it.md)).

```mermaid
flowchart TD
  start(["TaskSpec"]) --> caps{"Capabilities the task requires<br/>available on Airflow?"}
  caps -- no --> err(["DAG fails to build,<br/>naming the task"])
  caps -- yes --> kind{"action"}
  kind -- "a Python callable" --> py["PythonOperator<br/>templated params rendered by Airflow"]
  kind -- "a named action" --> reg["Airflow ActionRegistry:<br/>operator factory of the action"]
  reg --> cloud{"Cloud action, provider package installed<br/>and DEBUSSY__AIRFLOW__USE_PROVIDER_OPERATORS<br/>not false?"}
  cloud -- yes --> prov["Provider operator<br/>(BigQuery, Dataproc, GCS, S3...)"]
  cloud -- no --> fb["DebussyActionOperator<br/>runs the local implementation in the task<br/>(warning: no deferrable mode, job links, OpenLineage)"]
  reg -. "neutral actions<br/>(rdbms.*, credentials.*, storage.to_rdbms)" .-> own["Debussy's own operator"]
  reg -. "synthetic.*" .-> task["DebussyActionOperator"]
  py --> opts
  prov --> opts
  fb --> opts
  own --> opts
  task --> opts
  opts["doc_md, retries<br/>always_run: trigger_rule all_done"] --> done(["Operator in the DAG"])
```

## 6. Provider registry

Each provider declares what it offers, and consumers read the merged declarations, so adding a provider does not touch core ([ADR-0042](adr/0042-components-depend-in-one-direction-through-a-registry.md)). The packages are found through the entry points of the installed distributions, so a provider can also come from a distribution of its own ([ADR-0044](adr/0044-packages-are-found-through-entry-points.md)). Engines, pipeline types and orchestrators are found the same way:

| Entry points | Name | What it names |
| --- | --- | --- |
| `debussy.providers` | the provider | a package with declarations |
| `debussy.engines` | the engine | a package with declarations |
| `debussy.pipelines` | the pipeline package | a package that declares `COMPOSITION_TYPES` |
| `debussy.orchestrators` | the orchestrator, and the key of its settings under `pipeline:` | its package |
| `debussy.task_connections` | a variable the orchestrator's tasks have | the module that reads its connections |
| `debussy.airflow_integrations` | the provider, or `rdbms` for the relational databases | the module with what only Airflow has for it |

```mermaid
flowchart LR
  subgraph providers["entry points debussy.providers"]
    gcp["cloud.gcp"]
    aws["cloud.aws"]
    azure["cloud.azure"]
    nocloud["cloud.nocloud"]
    actian["platform.actian"]
    database["database.mysql, .postgresql,<br/>.mssql, .sqlite"]
    sftp["transfer.sftp"]
    other["a provider of<br/>another distribution"]
  end
  decl["Declarations in each package's __init__<br/>WAREHOUSES, WAREHOUSE_SQL, WAREHOUSE_CONNECTIONS, RDBMS, BUCKETS, BUCKET_URIS,<br/>FILE_SYSTEMS, STORAGE_SCHEMES, STORAGE_DESTINATIONS,<br/>SPARK_RUNNERS, SPARK_STORAGE, SECRET_STORES,<br/>LOCAL_ACTIONS, SCAFFOLD, ENVIRONMENT, EXTRAS"]
  reg["debussy.registry.providers.declared(name)<br/>merges the dictionaries"]
  providers --> decl
  decl --> reg
  reg --> routing["routing<br/>warehouse, rdbms, spark, storage, resources"]
  reg --> conn["connections<br/>secrets, staged credentials, drivers"]
  reg --> envdecl["core.config.environment<br/>scaffold, validation"]
  reg --> loc["orchestrator.local<br/>action registry"]
  integ["entry points debussy.airflow_integrations<br/>orchestrator.airflow.integrations: gcp, aws, azure, sftp,<br/>rdbms"]
  integ --> afl["orchestrator.airflow<br/>action registry, storages, connections"]
```

The box lists the main declarations read through `declared()` on 2.0.0rc2; the full list, with what each one means, belongs in the wiki's "Where to add things". What only Airflow has for a provider (operators, hooks, its connections) is in the integrations, which `debussy.registry.orchestrators` finds and the Airflow orchestrator loads ([ADR-0041](adr/0041-what-only-an-orchestrator-has-lives-with-it.md)).

A relational database is declared in `RDBMS`: its name and the module with its aliases, drivers, read-only statement, upsert, column types and the functions that list its tables and describe a query, for `debussy new pipeline` and `debussy schema` ([ADR-0045](adr/0045-each-database-has-one-entry-in-a-registry.md)). The engines and the orchestrators ask `debussy.routing.rdbms` for the entry of the type a pipeline or a connection gives, so they name no database.

### Adding a relational database

Oracle, for example, takes these changes and none in the engines, the pipelines or the local orchestrator:

1. **Its provider**, `src/debussy/provider/database/oracle/`: the entry, with the aliases, the driver, the JDBC class and URL, the read-only statement, the two maps of column types, and the functions `tables`, `describe` and `quote`. With an upsert, it is also a destination of the reverse ETL. The package's `__init__.py` declares the entry in `RDBMS`.
2. **`pyproject.toml`**: the package in the entry points `debussy.providers`, and an extra with the driver (`oracle`). Install the clone again after changing it.
3. **Airflow**, in `orchestrator/airflow/integrations/rdbms.py`: the type of its Airflow connections, the Airflow provider package with their hook, and the extra that installs it (`airflow-oracle`). A database with a reader of its own (`read_query`), such as Ingres, skips this step: Airflow reads it as a local run does.
4. **Tests**: each native type to ISO and back, in `tests/provider/test_rdbms.py`, and what its catalog says of a query, in `tests/provider/test_rdbms_catalog.py`.

The docstring of `debussy.routing.rdbms` lists every name an entry can have. A document store, such as MongoDB, is not in this registry, whose entries have SQL, JDBC and column types: it needs a declaration and a router of its own.

## 7. A data ingestion movement

Each movement of an `rdbms_ingestion` pipeline runs these steps; movements are independent, so a failure in one leaves the others as they were. The engine decides how the source reaches the raw vault: pandas inside the task, or a Spark job on the environment's runner. Spark needs the source's credentials outside Debussy's process, so they are staged in the staging bucket for the job and deleted whatever the outcome ([ADR-0016](adr/0016-secrets-never-in-files-credentials-staged-per-run.md), [ADR-0017](adr/0017-spark-as-an-engine-with-pluggable-runners.md)).

```mermaid
flowchart TD
  begin(["Start of the movement<br/><small>begin_dag, log_input</small>"]) --> create["create_empty_table<br/>warehouse.create_table"]
  create --> update["update_table_resources<br/>warehouse.update_table"]
  update --> engine{"engine"}
  engine -- "pandas (default)" --> pandas["rdbms_to_raw_vault<br/>rdbms.to_storage<br/>read-only session, Parquet + _hash_key"]
  engine -- spark --> stage["stage_credentials<br/>credentials.stage"]
  stage --> runtime{"runner has a runtime?<br/>(dataproc cluster)"}
  runtime -- yes --> startspark["start_spark<br/>spark.start"]
  runtime -- "no (dataproc_serverless, local)" --> submit
  startspark --> submit["jdbc_to_raw_vault<br/>spark.submit<br/>JDBC read, Parquet + _hash_key"]
  submit --> stopq{"runtime started?"}
  stopq -- yes --> stopspark["stop_spark<br/>spark.stop (always runs)"]
  stopq -- no --> delete
  stopspark --> delete["delete_credentials<br/>credentials.delete (always runs)"]
  pandas --> load
  delete --> ok{"extraction succeeded?"}
  ok -- yes --> load["load_raw_vault_to_raw_table<br/>warehouse.load<br/>replaces the window's partition"]
  ok -- no --> failed(["movement failed:<br/>nothing loaded, credentials gone"])
  load --> finish(["End of the movement<br/><small>EndMotif</small>"])
```

## 8. A reverse ETL movement

A reverse ETL movement builds its result in the warehouse, exports it to storage, and delivers it to a database or to another storage. Rerunning a logical date replaces that date's partition in the reverse ETL table; a database destination is upserted by its primary key ([ADR-0022](adr/0022-backend-neutral-reverse-etl-idempotent-per-run-date.md)). With the Spark load, the rows go to a staging table first and are merged in one transaction, so a failed run leaves the destination as it was.

```mermaid
flowchart TD
  begin(["Start of the movement<br/><small>begin_dag, log_input</small>"]) --> q1["query_to_reverse_etl_table<br/>warehouse.query<br/>replaces the date's partition"]
  q1 --> q2["reverse_etl_table_to_temp_table<br/>warehouse.query"]
  q2 --> export["export_temp_table_to_storage<br/>warehouse.extract<br/>Parquet or CSV, one or many files"]
  export --> dest{"destination"}
  dest -- "storage (gcs, s3, adls, sftp, local)" --> copy["storage_to_&lt;destination&gt;<br/>storage.to_storage"]
  dest -- database --> engine{"engine"}
  engine -- "pandas (default)" --> batches["storage_to_rdbms<br/>storage.to_rdbms<br/>upsert and commit per batch_size rows"]
  engine -- spark --> stage["stage_credentials<br/>credentials.stage"]
  stage --> files["files_to_staging<br/>spark.submit<br/>JDBC into &lt;table&gt;__dby_&lt;id&gt;"]
  files --> merge["merge_staging<br/>rdbms.merge<br/>one transaction, by primary key"]
  merge --> drop["drop_staging<br/>rdbms.drop_table (always runs)"]
  drop --> delete["delete_credentials<br/>credentials.delete (always runs)"]
  copy --> finish(["End of the movement<br/><small>EndMotif</small>"])
  batches --> finish
  delete --> finish
```

With the pandas load, a run that fails halfway keeps the batches it committed, and a rerun upserts them again. A destination without a primary key gets plain inserts, so a rerun duplicates its rows. Give it one.

## 9. A task in a local run

`debussy run` runs the plan's tasks in topological order (`src/debussy/orchestrator/local/runner.py`). After the first failure no other task starts, except the `always_run` ones (cleanup). The run summary records each task's state, and `--resume` reads it back.

```mermaid
stateDiagram-v2
  direction LR
  [*] --> Selected
  [*] --> skipped : not selected by --only or --from
  [*] --> kept : --resume, not selected<br/>(earlier state and result kept)

  state Selected {
    [*] --> Waiting
    Waiting --> upstream_failed : an upstream task did not succeed
    Waiting --> not_run : the run already failed elsewhere
    Waiting --> Running : upstream done, or always_run
    Running --> Running : failed, attempt < 1 + retries<br/>(wait --retry-delay)
    Running --> success
    Running --> failed : last attempt failed
  }

  success --> [*]
  failed --> [*]
  upstream_failed --> [*]
  not_run --> [*]
  skipped --> [*]
  kept --> [*]
```

Only `success` and `skipped` let downstream tasks run, and the run succeeds when every task ends in one of them. `--resume` without `--only` or `--from` selects the tasks that did not succeed. Their downstream tasks then see the earlier results through `ti.xcom_pull` and `task_result`.
