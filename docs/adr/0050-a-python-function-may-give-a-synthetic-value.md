# ADR-0050: A Python function may give a synthetic value

- **Status**: Accepted
- **Date**: 2026-12-29

**Context.** [ADR-0049](0049-synthetic-data-is-numbered-rows-written-to-the-source.md) ships `synthetic_to_rdbms` with twelve built-in generators and leaves the ones written in Python for later, since they need rules: what a function receives, and how its rows stay the same in every run. Each built-in generator makes a column on its own, so data whose values follow from one another (an order code with the day of the order, a note that depends on its channel, a delivery some days after it) cannot be made. A language of expressions in the YAML would have to be designed and maintained, and would still do less than Python.

**Decision.** The generator `callable` names a function, `module:name`, and its `params`.

- The function is called once per row with a `random.Random`, the row so far and the `params` as keyword arguments. The generator is seeded with the hash that ADR-0049 gives the column and the row, so the value does not depend on the run. The row has the columns declared before the function's own: the order of the YAML is the order of the values, and there are no cycles.
- When an update changes a row, the function is called again with the same random numbers and the changed row, so what follows from a changed value changes too. `regenerate` gives other random numbers.
- A function makes no primary key. A table that references another computes the parent's keys without making its rows, and a key never changes.
- The module is imported where the task runs, from an installed package or from the DAGs folder, which `debussy run` adds to the end of the import path as Airflow does. `debussy validate` and the build of a DAG check the form of the name and import nothing.
- A value that its column cannot hold is an error that names the table, the column and the function. A number may lose the decimal places the type does not have.

**Consequences.** Any rule can be written, tested and reused as ordinary Python, and the YAML still shows which column has one. A function that reads the clock, the network or another source of random numbers breaks the promise that running again gives the same rows, and Debussy cannot detect it. The YAML runs code by name, so whoever can write a pipeline file can run any function installed where it runs, and pipeline files need the same trust as DAG files. A mistake in a function only shows when the task runs. One call per row is slower than the built-in generators, which work on whole columns. Every column with a function accepts nulls in the database, since the function may return none.

**References.** [#219](https://github.com/debussy-labs/debussy/issues/219), [ADR-0049](0049-synthetic-data-is-numbered-rows-written-to-the-source.md), [docs/local.md, Python functions](../local.md#python-functions).
