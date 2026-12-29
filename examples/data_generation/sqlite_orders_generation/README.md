# Synthetic data made by Python functions

A `synthetic_to_rdbms` pipeline whose values follow from one another: the orders of a shop. The YAML names functions of [`generators.py`](generators.py) for what the built-in generators cannot make:

- an order code with the day of the order,
- a delivery date, some days after the order,
- a note that depends on the channel of the order,
- an e-mail made from the name.

[Synthetic data](../../../docs/local.md#python-functions) explains what a function receives and what it must respect.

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
