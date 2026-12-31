# Troubleshooting

Read the whole message: Debussy's errors usually name the fix. Change one thing, run the same check again, and stop to ask the user when the fix needs access or a decision that is theirs.

## The command could not run (exit code 2)

| Message | Meaning | Fix |
| --- | --- | --- |
| `invalid choice: 'new'`, `unrecognized arguments: --json` | Debussy is too old for this skill | Upgrade it, as in step 1 |
| `No module named '...': pip install "debussy[...]"` | The extra of a database or a cloud is missing | Install the extra it names, in the project's virtual environment |
| `The connection ... is not set`, `Connection '...' is not set` | Your shell does not have the variable | Load the user's file in the same command ([connections.md](connections.md)) |
| `DEBUSSY__CONNECTION__... is not JSON` | The value has a mistake, often a quote in the password | The user corrects it: do not open the file |
| `The source connection has no "type"` | The JSON has no `type` | The user adds one of the types it lists |
| `The source connection's file does not exist` | A wrong path of a SQLite file, or a relative one | Use the absolute path |
| `Cannot connect to the source: ...` | The host, the port, the user, the password, or a network that does not reach the database | Ask the user to check the connection, and the VPN or proxy if there is one. The message hides the host and the user on purpose |
| `Cannot read the table ...` | No such table, or the user may not read it | Check the name; for another schema, use `--schema` or `<schema>.<table>` |
| `Not in a project`, `No environment.yaml found` | The command runs outside the project | Go to the project's folder, or create the project |
| `... exists: pass --force to overwrite it` | The pipeline exists | Ask first: `--force` replaces the user's edits. Or use another id |
| `There is no question ...: the keys are ...` | A wrong `--set` key | Use one of the keys it lists |

## A check found a problem (exit code 1)

- **`debussy schema check`**, in `movements`: each of `differences` has the `column`, its type in the definition (`declared`) and in the `source`. `missing`: add it to the definition. `retyped`: the declared type does not hold the source's values, so widen it. `extra`: the query no longer returns it. `new_columns` alone gives exit code 0, unless `--strict`. `new_columns_error` says why it did not look for new columns, which is normal for a query with a `JOIN`, a `GROUP BY` or a subquery.
- **`debussy validate`**, in `workflows`: each of `problems` has the `task_id` and the `message`. Usually an action that runs only on Airflow, or a type the warehouse cannot hold.
- **`debussy env check`**, in `resources`: `missing` does not exist yet. `unknown` could not be checked, and `error` says why: credentials or a permission, which are the user's to fix.

## A run failed (exit code 1)

The last lines name each failed task and its error. The summary, whose path is there too, has every task's state and error.

| Error | Meaning | Fix |
| --- | --- | --- |
| `Connection '...' is not set` | `validate` does not check the connection | Load the user's file in the same command |
| `The data interval is empty` | Synthetic data needs a window | Give `--data-interval-end` |
| `Table ... exists without the column ...` | A synthetic table exists, and the new column is a key or may not be null | Ask, then drop the tables, or delete the SQLite file, and start from the first day |
| `Column ...: a value does not fit in ...` | The type in the table definition is too narrow | Widen it in `table_schemas/`, then see the note below |
| `Could not set lock on file` | Another program has the DuckDB file open | The user closes it: a DuckDB shell, an editor or another run |
| `Relative path in absolute URI` | A `:` or a space in the raw vault's folders, with the Actian warehouse | In `storage_partition_schema`, write the times as `%Y-%m-%dT%H-%M-%S` |
| 403, `permission denied`, expired credentials | The account may not do it | The user signs in again or grants the permission |

Then continue the run with `--resume` and the path of its summary: it runs only what did not succeed.

**A table keeps the types of its columns.** After you change a type in a table definition, a table that already exists does not change, and the run says nothing. In the local warehouse, ask, delete `.debussy/local/data/warehouse.duckdb` and run the dates again: that file has every table of the project, so say so. In another warehouse, the user decides how to alter or rebuild the table.

## A run succeeded, but there are no rows

- `--data-interval-end` was left out, so the window was empty.
- The window has no data: ask for a date that has, or look at the column of the `WHERE`.
- The source is synthetic, and the first window starts after its history: see [synthetic-data.md](synthetic-data.md), step 5.
- The source's times are in another time zone than the window, which is in UTC.
