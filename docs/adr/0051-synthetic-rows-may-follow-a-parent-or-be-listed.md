# ADR-0051: Synthetic rows may follow a parent or be listed

- **Status**: Accepted
- **Date**: 2026-12-29

**Context.** [ADR-0049](0049-synthetic-data-is-numbered-rows-written-to-the-source.md) gives each table its own number of rows over time, and a foreign key picks any row of the parent that exists by then. Common sources do not look like that. An order has a few items, created with it, where a random pick gives one order thirty of them, months later. A list of categories has rows that somebody chose. And a chart of two years is flat, with no trend and no season of the year. The rows still have to follow only from the YAML and the seed, whatever the data intervals, with no lookup in the database.

**Decision.** How many rows a table has comes from one of three places:

- **Its own volume**, as before, which now has `growth` (a yearly rate, compounded, from `start_date`) and weights for the months. The growth and the weights shape the history too, not only the new rows.
- **Its parent** (`volume.per_parent`). The hash of each parent row draws how many children it has, from a list with weights or a Poisson distribution. The children are numbered in the order of their parents and created at the same moment as theirs. So the rows of a table are still numbered as they are created, a new parent never changes the number of an earlier child, and the parent of a child follows from its number. The generator `position` is the place of a child among its parent's.
- **The pipeline file** (`rows`), as a list or as a CSV file read when the pipeline is loaded. The rows exist at any time, whatever the moment of the row that references them, and are at most 10,000, since each task carries them in its parameters. A field may be the weight of its row in a reference.

**Consequences.** Hourly runs still create the same rows as a daily one, and a table of children may have children of its own. A child cannot come later than its parent, so a payment some days after its order is a table with its own volume, or a date made by a function ([ADR-0050](0050-a-python-function-may-give-a-synthetic-value.md)). A task draws the number of children of every parent row up to its interval, which takes memory in proportion to them, though not a query. The trend and the seasons are of the whole table: one that differs by category needs a table for each. A change of the CSV file is a change of the pipeline, and removing a row from it does not delete it from the database.

**References.** [#226](https://github.com/debussy-labs/debussy/issues/226), [ADR-0049](0049-synthetic-data-is-numbered-rows-written-to-the-source.md), [docs/local.md, Synthetic data](../local.md#synthetic-data).
