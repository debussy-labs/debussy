# ADR-0054: Data vaults and star schemas are declared, and Debussy writes their SQL

- **Status**: Accepted
- **Date**: 2026-12-30

**Context.** A `sql_transformation` ([ADR-0047](0047-sql-transformations-run-on-the-warehouse-without-dbt.md)) writes any table, but its user writes every `SELECT`. In a data vault or a star schema most of that SQL is mechanical: the first time a key was seen, the versions of a row, the last one, and the joins between them. It is long, it repeats, and its mistakes are quiet, so projects skip the modeling. Other tools generate it for one warehouse, through dbt macros, or with a runtime of their own. Debussy has what a generator needs: the raw tables keep every version that was loaded, and the order of the tables comes from their SQL.

**Decision.** Two new pipeline types join the data transformation family. `data_vault` declares business keys, links, satellites and reference tables. `dimensional_model` declares dimensions and facts, over a data vault or directly over tables. Debussy compiles each model to the `SELECT`s of a `sql_transformation`, one per table, and that type orders and runs them. There is no new action, runtime or dependency.

- **Rebuilt on every run.** The tables follow only from the raw layer, so a rerun is safe and late data falls in its place. Loading only what is new is a later decision.
- **Business keys, not hashes.** A hash depends on how each warehouse turns a value into text.
- **The generated SQL is standard, and each warehouse declares what differs.** The compiler writes ISO SQL, as the column types are ISO ([ADR-0036](0036-column-types-follow-iso-sql.md)), and takes from the warehouse's provider the few parts that change, such as quotes and type names. It builds the SQL from the model, so nothing has to parse or translate SQL text. The expressions that users write are sent as they are: standard ones run on every warehouse.
- **A join never multiplies rows.** The model says which key determines which, and a fact follows its links only in that direction. What it cannot follow so is refused by `debussy validate`.
- **A fact may arrive before its dimension.** The dimension also has the keys that only the facts know, with empty attributes and `is_inferred` true, and the next run fills them in. So no sale is lost in a join, with a vault or without one, and there is nothing to configure.
- **Dimensions have the current values.** One with history needs each fact to point to the version of its date, so asking for it is refused until that is built.
- **The user decides, the rules propose.** `debussy new pipeline` proposes a model from the primary and foreign keys of the source, or from the names of the columns, and the user confirms it. No language model is involved.
- **SQL stays available.** A column may be an expression, and a table that the model cannot describe is a `sql_transformation`.
- The keys are provisional in 2.0: a minor release may change them.

**Consequences.** A project goes from the source to a star schema with little SQL, on every warehouse, and `debussy plan` can show all of it. The compiler is tested as text and against the hand-written examples. A rebuild reads the whole raw layer, which costs more as it grows, and raw rows that are deleted take their history with them. Rows deleted in the source are not noticed. Two systems that number the same customer differently need a table that says which is which. Every special case asks for another key in the YAML, so the scope stays small: hash keys, point-in-time tables, bridges, effectivity satellites and snapshots are left out. A date dimension, an unknown member and checks of the grain and of orphan keys come later.

**References.** [#247](https://github.com/debussy-labs/debussy/issues/247), [#248](https://github.com/debussy-labs/debussy/issues/248), [#249](https://github.com/debussy-labs/debussy/issues/249), [#250](https://github.com/debussy-labs/debussy/issues/250), [#251](https://github.com/debussy-labs/debussy/issues/251), [ADR-0047](0047-sql-transformations-run-on-the-warehouse-without-dbt.md), [ADR-0038](0038-the-cli-scaffolds-projects-and-pipelines-from-the-source.md), [ADR-0014](0014-an-opinionated-layer-model-tracer.md), [#173](https://github.com/debussy-labs/debussy/issues/173), [#144](https://github.com/debussy-labs/debussy/issues/144).
