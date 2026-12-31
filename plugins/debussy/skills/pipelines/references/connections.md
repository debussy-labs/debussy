# Connections

A pipeline names a connection by its id. On this machine the id is an environment variable with a JSON object: `shop_db` is `DEBUSSY__CONNECTION__SHOP_DB` (upper case, with `-` and `.` as `_`).

## Have the user store it

Your shell does not see a variable that the user exports in another terminal. So the user writes the variables to a file outside the project, which each of your commands loads. Give them this to run in their own terminal, with the keys of their database:

```bash
mkdir -p ~/.config/debussy
touch ~/.config/debussy/shop.env
chmod 600 ~/.config/debussy/shop.env
```

Then they open the file in an editor and write one line per connection:

```bash
export DEBUSSY__CONNECTION__SHOP_DB='{"type": "mysql", "host": "...", "port": 3306, "user": "...", "password": "...", "database": "..."}'
```

Ask them to fill in the file, not to paste its text here. A `'` in a password is written `'\''`, and a `"` or a `\` takes a `\` before it.

Check that the variable is set, without showing it:

```bash
. ~/.config/debussy/shop.env && [ -n "${DEBUSSY__CONNECTION__SHOP_DB:-}" ] && echo "shop_db is set"
```

Load the file in every command that needs the connection:

```bash
. ~/.config/debussy/shop.env && debussy schema check pipelines/shop_orders/composition.yaml --json
```

If the user starts you from a shell that already has the variable, or has it in a secret manager, use that instead: `--source` also takes `env:<VARIABLE>`, `file:<path>` (a file with only the JSON) or `projects/<project>/secrets/<name>` (Google Secret Manager).

Recommend a database user that can only read. Debussy opens a read-only session on every source but SQL Server, which has none.

## Databases

| `type` | Extra | Keys besides `type` |
| --- | --- | --- |
| `mysql` | `mysql` | `host`, `port` (3306), `user`, `password`, `database` |
| `postgresql` | `postgresql` | `host`, `port` (5432), `user`, `password`, `database` |
| `mssql` | `mssql` | `host`, `port` (1433), `user`, `password`, `database` |
| `sqlite` | none | `path`, the absolute path of the file |
| `ingres` | `actian` (ODBC) or `actian-jdbc` (JDBC, with Java) | `host`, `port`, `user`, `password`, `database`; see the [local runs guide](https://github.com/debussy-labs/debussy/blob/main/docs/local.md#rdbms-ingestion-with-pandas) |

`url`, a SQLAlchemy URL, replaces the other keys.

SQLite has no secret, so you can set it yourself:

```bash
export DEBUSSY__CONNECTION__SHOP_DB='{"type": "sqlite", "path": "/absolute/path/shop.db"}'
```

## Clouds and warehouses

| Platform or warehouse | Extra | Credentials on this machine |
| --- | --- | --- |
| no cloud, DuckDB | `nocloud` | none |
| Google Cloud, BigQuery | `gcp` | the user runs `gcloud auth application-default login`, or sets `DEBUSSY__GCP__<ID>` with a `key_path` |
| AWS | `aws` | the AWS CLI's own (`aws configure`), or `DEBUSSY__AWS__<ID>` |
| Azure | `azure` | `az login`, or `DEBUSSY__AZURE__<ID>` |
| Actian warehouse | `actian` or `actian-jdbc` | `DEBUSSY__CONNECTION__<ID>`, with the id in `warehouse.connection_id` |

`<ID>` is the `connection_id` of `platform` in `environment.yaml`. These variables go in the same file as the databases'. The commands that sign in are for the user to run.
