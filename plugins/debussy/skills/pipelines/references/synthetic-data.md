# Synthetic data

A `synthetic_to_rdbms` pipeline fills a database with data that looks real: related tables with keys, a history, and new rows and changes on every run. Use it when the user has no source to ingest from, or wants a demo, a workshop or a test. An ordinary ingestion then reads the database, and a reverse ETL can send the result to another one.

It needs a Debussy whose `debussy new pipeline --help` lists `synthetic_to_rdbms`, and the extra `synthetic`: `"debussy[nocloud,synthetic]"`, with the extra of the database.

**Give it a database of its own. Never point it at one that holds other data.** It creates the tables, and in a table that exists it adds columns and replaces the rows that have the same keys, with no warning. Ask the user to confirm that the database is for this, and ask before the first run (rule 2 of the skill).

## 1. The interview

Ask what the data is for and which business it shows. Then propose the whole model in one message, as a short list the user can correct, instead of a question per column:

- **Tables**: 3 to 6, each with its columns and types, what one row is, and the tables it refers to.
- **Rows**: how many at the start, over which history (a year by default), and how many new ones a day. Start small, with less than 100,000 rows in all: it is quick to run again.
- **What makes it look real**: the values of each category and how frequent they are, the size of the amounts, which rows get most of the others (a few customers buy most of the orders), the busy days or months, and the growth.
- **What changes later**: a status that moves on, a price that changes, an account that closes.
- **Language** of the names and addresses (`locale`, such as `en_US` or `pt_BR`).
- **Where**: a new SQLite file by default, which needs no server. Or an empty MySQL, PostgreSQL or SQL Server database, with a user that may create tables: another connection than the read-only one of the ingestion ([connections.md](connections.md)).

If the user describes real tables, use their names and types, and never copy real rows or personal data into the YAML.

## 2. Write the first version

One `--movement` per table, the parents first:

```bash
debussy new pipeline shop_data --type synthetic_to_rdbms --destination-type sqlite --connection shop_db --schedule @daily --start-date 2026-01-01 --movement customers --columns "name varchar(100), email varchar(120), segment varchar(20)" --rows 1000 --per-day 5 --movement products --columns "name varchar(80), price decimal(8,2)" --rows 20 --movement orders --references customers --columns "status varchar(20)" --rows 5000 --per-day 80 --movement order_items --references orders,products --columns "quantity integer" --per-parent 1-4 --no-input
```

It adds the primary key (`customer_id` for `customers`), the foreign keys, `created_at` and `updated_at`, and chooses a generator for each column from its name and type.

- `--per-parent 1-4` gives each row of the first of `--references` from 1 to 4 rows, in place of `--rows` and `--per-day`.
- The schedule needs regular intervals, such as `@daily` or `@hourly`.

## 3. Make it look real

Edit `pipelines/shop_data/composition.yaml` with what you agreed:

- **Replace every generator with a `# TODO`**: the command only guessed. A category gets its real values and weights.
- **Add a `description` to each table and column.** It becomes a comment in the database, which data catalogs show (SQLite has none).
- Add the weights, the changes and the seasonality.

For the model above:

```yaml
movements:
  - name: customers
    description: The people who buy in the shop.
    primary_key: [customer_id]
    volume: {initial: 1000, history: 365d, per_day: {poisson: {lam: 5}}, growth: 0.5}
    columns:
      - {name: customer_id, type: BIGINT, generator: {sequence: {}}}
      - {name: name, type: VARCHAR(100), generator: {faker: name}}
      - {name: email, type: VARCHAR(120), generator: {faker: email, unique: true}, null_fraction: 0.02}
      - name: segment
        type: VARCHAR(20)
        description: The size of the customer's account.
        generator: {choice: {values: [retail, smb, enterprise], weights: [0.80, 0.17, 0.03]}}
      - {name: created_at, type: TIMESTAMP, generator: {created_at: {}}}
      - {name: updated_at, type: TIMESTAMP, generator: {updated_at: {}}}
      - name: deleted_at
        type: TIMESTAMP
        description: When the account was closed, if it was.
        generator: {constant: null}
    updates:
      fraction_per_window: 0.01
      columns: {segment: {transitions: {retail: [smb], smb: [enterprise]}}}
    soft_deletes: {fraction_per_window: 0.002, column: deleted_at}
  - name: products
    description: What the shop sells. A list that does not grow.
    primary_key: [product_id]
    rows:
      - {product_id: 1, name: Notebook, price: 12.50, weight: 5}
      - {product_id: 2, name: Pen, price: 2.90, weight: 8}
      - {product_id: 3, name: Backpack, price: 89.00, weight: 1}
    columns:
      - {name: product_id, type: BIGINT}
      - {name: name, type: VARCHAR(80)}
      - {name: price, type: "DECIMAL(8, 2)"}
  - name: orders
    description: What the customers bought.
    primary_key: [order_id]
    foreign_keys:
      - {columns: [customer_id], references: {movement: customers, columns: [customer_id]}}
    volume:
      initial: 5000
      history: 365d
      per_day: {poisson: {lam: 80}}
      seasonality: {weekday: [1.0, 1.0, 1.0, 1.1, 1.3, 1.6, 0.7]}
    columns:
      - {name: order_id, type: BIGINT, generator: {sequence: {}}}
      - name: customer_id
        type: BIGINT
        description: A few customers buy most of the orders.
        generator: {reference: {zipf: {a: 1.2}}}
      - name: status
        type: VARCHAR(20)
        generator: {choice: {values: [created, paid, shipped, cancelled], weights: [0.10, 0.60, 0.25, 0.05]}}
      - {name: created_at, type: TIMESTAMP, generator: {created_at: {}}}
      - {name: updated_at, type: TIMESTAMP, generator: {updated_at: {}}}
    updates:
      fraction_per_window: 0.02
      columns: {status: {transitions: {created: [paid, cancelled], paid: [shipped]}}}
  - name: order_items
    description: The products of each order.
    primary_key: [order_item_id]
    foreign_keys:
      - {columns: [order_id], references: {movement: orders, columns: [order_id]}}
      - {columns: [product_id], references: {movement: products, columns: [product_id]}}
    volume: {per_parent: {movement: orders, values: [1, 2, 3, 4], weights: [5, 3, 2, 1]}}
    columns:
      - {name: order_item_id, type: BIGINT, generator: {sequence: {}}}
      - {name: order_id, type: BIGINT, generator: {reference: {}}}
      - {name: product_id, type: BIGINT, generator: {reference: {weights: weight}}}
      - {name: quantity, type: INTEGER, generator: {poisson: {lam: 1.5}, min: 1}}
      - {name: created_at, type: TIMESTAMP, generator: {created_at: {}}}
      - {name: updated_at, type: TIMESTAMP, generator: {updated_at: {}}}
```

The [guide](https://github.com/debussy-labs/debussy/blob/main/docs/local.md#synthetic-data) explains every key, and the [schema](https://github.com/debussy-labs/debussy/blob/main/docs/schemas/synthetic_to_rdbms.schema.json) lists them. Do not invent a key or a generator. A value that no generator makes, such as a delivery date after the order's, can come from a [Python function](https://github.com/debussy-labs/debussy/blob/main/docs/local.md#python-functions) (`callable`). Use one only when the user needs it, and show the code: the run executes it.

## 4. Generate

```bash
debussy validate pipelines/shop_data/composition.yaml --json
```

After a yes, run the first day, which also writes the history:

```bash
debussy run pipelines/shop_data/composition.yaml --logical-date 2026-01-01 --data-interval-end 2026-01-02 --quiet
```

Then show the user the rows of each table and a few of them, and ask if they look right. The data depends only on the YAML, so the same file gives the same rows.

**To change the model after a run**, the tables have to be emptied and filled again from the first day: add `--param reset=true` to its run. It deletes every row of the pipeline's tables, so ask first. A column whose type changed, or a new key, needs a new table: with SQLite, ask and delete the file.

## 5. Ingest it

Create the ingestion as in step 4 of the skill, with the database as the source:

```bash
debussy new pipeline shop_orders --type rdbms_ingestion --source shop_db --tables customers,products,orders,order_items --schedule @daily --start-date 2026-01-01 --no-input
```

**The first run has to read the whole history**, which is older than the first day. Start its interval before the history: `--start-date` less the longest `history`.

```bash
debussy run pipelines/shop_orders/composition.yaml --logical-date 2026-01-01 --data-interval-start 2025-01-01 --data-interval-end 2026-01-02 --local --quiet
```

Compare the number of rows in the source and in the warehouse: they are the same after this run.

For each day that follows, generate it and then ingest it, in order and with no gap:

```bash
debussy run pipelines/shop_data/composition.yaml --logical-date 2026-01-02 --data-interval-end 2026-01-03 --quiet
debussy run pipelines/shop_orders/composition.yaml --logical-date 2026-01-02 --data-interval-end 2026-01-03 --local --quiet
```

## 6. The rest of the cycle

To show the whole of it, turn the raw tables into the numbers of the business ([transformations.md](transformations.md)), and send a result to another database, such as a SQLite file for a CRM ([reverse-etl.md](reverse-etl.md)).
