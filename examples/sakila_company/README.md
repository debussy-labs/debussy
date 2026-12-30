# A whole data platform: sakila_company

A DVD rental company has three systems, and each one has its part of the [sakila](https://dev.mysql.com/doc/sakila/en/) sample database. Nine pipelines fill them with synthetic data, load them, reconcile them in a data vault, build a star schema from it, and give the CRM back what it cannot know alone. Everything runs on your machine, with no cloud.

| System | Database | Its tables |
| --- | --- | --- |
| Stores (point of sale) | MySQL | `store`, `staff`, `inventory`, `rental`, `address`, `city`, `country`, and what the stores know of a `customer` |
| Film catalog | PostgreSQL | `film`, `actor`, `category`, `language`, `film_actor`, `film_category` |
| CRM and billing | SQL Server | `customer`, `payment`, the `rental` that a payment is for, and `customer_summary` |

```mermaid
flowchart LR
  subgraph sources [Systems]
    store[("Stores<br/>MySQL")]
    catalog[("Film catalog<br/>PostgreSQL")]
    crm[("CRM and billing<br/>SQL Server")]
  end
  store --> raw[Raw tables]
  catalog --> raw
  crm --> raw
  raw --> vault[Data vault<br/>trusted dataset]
  vault --> star[Star schema<br/>refined dataset]
  star -- customer_summary --> crm
```

| Order | Folder | Pipelines |
| --- | --- | --- |
| 1 | [`data_generation`](data_generation) | `sakila_store_generation`, `sakila_catalog_generation`, `sakila_crm_generation`: the rows of a day, and changes to older ones |
| 2 | [`data_ingestion`](data_ingestion) | `sakila_store_ingestion`, `sakila_catalog_ingestion`, `sakila_crm_ingestion`: a full load on the first day, then what changed |
| 3 | [`data_transformation`](data_transformation) | [`sakila_data_vault`](data_transformation/sakila_data_vault), then [`sakila_star_schema`](data_transformation/sakila_star_schema) |
| 4 | [`reverse_etl`](reverse_etl) | `sakila_crm_reverse_etl`: rentals, amount paid, last rental and favorite category of each customer |

The pipelines of one step do not depend on each other, except for the star schema, which reads the vault. No pipeline waits for another one: `run_day.sh` runs them in order, and an orchestrator needs schedules that leave time for the step before.

## Run it

From the root of the repository, with Docker:

```bash
pip install -e ".[nocloud,synthetic,mysql,postgresql,mssql]"
cd examples/sakila_company

# A password for the three databases: 8 characters or more, with upper case, lower case and digits.
read -rs SAKILA_PASSWORD && export SAKILA_PASSWORD
docker compose up --wait

./run_day.sh 2026-01-01
./run_day.sh 2026-01-02
./run_day.sh 2026-01-03
```

The revenue by category and country, from three systems:

```bash
python -c "import duckdb; print(duckdb.connect('.debussy/local/data/warehouse.duckdb').sql('SELECT category, country, SUM(amount) AS revenue FROM debussy_refined.sakila_fact_payment JOIN debussy_refined.sakila_dim_film USING (film_id) JOIN debussy_refined.sakila_dim_store USING (store_id) GROUP BY ALL ORDER BY revenue DESC LIMIT 10'))"
```

What to look at after some days:

- `sakila_dim_customer` has `emails_differ`: the CRM changed the email of some customers, and the stores did not hear about it. The vault keeps both, in `sakila_sat_customer_crm` and `sakila_sat_customer_store`.
- `sakila_sat_film` has the old and the new price of the films whose price changed.
- `customer_summary`, in SQL Server, has the summary of each customer.

`docker compose down` deletes the databases, and `rm -r .debussy` the warehouse. To start over, do both.

## With your own databases

Docker is only for those who have no databases at hand. For others, such as managed ones, set the connections before `run_day.sh`, as JSON objects. The pipelines do not change:

```bash
export SAKILA_STORE_WRITE_CONNECTION='{"host": "...", "port": 3306, "user": "...", "password": "...", "database": "sakila_company"}'
export SAKILA_STORE_CONNECTION='{"host": "...", "port": 3306, "user": "...", "password": "...", "database": "sakila_company"}'
```

- `SAKILA_<SYSTEM>_WRITE_CONNECTION` creates the tables and writes to them, for the generation and the reverse ETL. `SAKILA_<SYSTEM>_CONNECTION` only reads, for the ingestion; without it, the script uses the first one. The systems are `STORE`, `CATALOG` and `CRM`.
- **Give it new, empty databases.** The generation writes to tables named `customer`, `rental`, `film`..., and if yours already has them, it changes them.

## How the three databases agree

A `synthetic_to_rdbms` pipeline writes one database, and a foreign key does not cross to another. The rows match because the values depend only on the seed, the table, the column and the number of the row:

- `customer` and `rental` are defined the same way in the stores and in the CRM, so they get the same rows. Change one and you have to change the other: a test of Debussy checks it.
- The billing needs the customer of each payment, which it takes from its own `rental`.
- `film_id`, in the inventory, goes from 1 to 50, the films of the catalog.

The amount of a payment does not follow the price of the film, which is in another database.

## Next steps

- A real warehouse: write an environment with `debussy init`, and run the pipelines with `--env`.
- Other schedules, Spark and Dataproc: the [`mysql_sakila_ingestion`](../data_ingestion/mysql_sakila_ingestion) examples load the stores in three windows, and one of them [is written in Python](../data_ingestion/mysql_sakila_ingestion/mysql_sakila_ingestion_yamless.py).
- [Synthetic data](../../docs/local.md#synthetic-data) and [SQL transformations](../../docs/local.md#sql-transformations) explain the two pipeline types.

The films, the actors, the cities and the countries are from the sakila sample database, by Oracle, under the New BSD License.
