# Synthetic data whose rows and values follow from one another

A `synthetic_to_rdbms` pipeline for data with more structure than the built-in generators give on their own: the orders of a shop.

[`composition.yaml`](composition.yaml) says how many rows there are:

- the products are listed in [`products.csv`](products.csv), with the weight of each in the sales,
- the orders grow by half each year and change with the month and the weekday,
- each order has from 1 to 4 items, numbered and created with it.

It also names functions of [`generators.py`](generators.py) for the values that no built-in generator makes:

- an order code with the day of the order,
- a delivery date, some days after the order,
- a note that depends on the channel of the order,
- an e-mail made from the name.

In [Synthetic data](../../../docs/local.md#synthetic-data), "Rows for each parent" and "Listed rows" explain the first list, and [Python functions](../../../docs/local.md#python-functions) the second.

From the repository root:

```bash
pip install -e ".[nocloud,synthetic]"

mkdir -p .debussy/local/data/sources
export ORDERS_WRITE_CONNECTION='{"path": ".debussy/local/data/sources/orders.db"}'

debussy run examples/data_generation/sqlite_orders_generation/composition.yaml \
  --data-interval-start 2026-01-01 --data-interval-end 2026-01-02
```

The module `examples.data_generation.sqlite_orders_generation.generators` is found from the current directory (`--root` names another one). On Airflow it is found from the DAGs folder, which is always in the import path.

```bash
python -c "
import sqlite3
rows = sqlite3.connect('.debussy/local/data/sources/orders.db').execute(
    'SELECT code, deliver_on, channel, note FROM orders LIMIT 5'
)
print(*rows, sep='\n')
"
```
