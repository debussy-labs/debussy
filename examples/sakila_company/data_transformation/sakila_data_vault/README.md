# A data vault from three systems, then a star schema

A `data_vault` and a `sql_transformation` of [`sakila_company`](../../README.md), for a DVD rental company whose data is spread over three systems. Each one has its part of the [sakila](https://dev.mysql.com/doc/sakila/en/) sample database:

| System | Database | Its tables | Ingestion |
| --- | --- | --- | --- |
| Stores (point of sale) | MySQL | stores, staff, inventory, rentals, addresses, cities, countries, and what the stores know of a customer | [`sakila_store_ingestion`](../../data_ingestion/sakila_store_ingestion) |
| Film catalog | PostgreSQL | films, actors, categories, languages | [`sakila_catalog_ingestion`](../../data_ingestion/sakila_catalog_ingestion) |
| CRM and billing | SQL Server | customers, payments | [`sakila_crm_ingestion`](../../data_ingestion/sakila_crm_ingestion) |

```mermaid
flowchart LR
  mysql[("Stores<br/>MySQL")] --> raw[Raw tables]
  postgresql[("Film catalog<br/>PostgreSQL")] --> raw
  mssql[("CRM and billing<br/>SQL Server")] --> raw
  raw --> vault["sakila_data_vault<br/>trusted dataset"]
  vault --> star["sakila_star_schema<br/>refined dataset"]
```

1. `sakila_data_vault`, in this folder, reconciles the three in the trusted dataset (`DEBUSSY__TRUSTED_DATASET`).
2. [`sakila_star_schema`](../sakila_star_schema) reads only the vault, and writes dimensions and facts in the refined dataset (`DEBUSSY__REFINED_DATASET`).

The revenue of a film in a store needs all three: the amount is in the billing, the store in MySQL, and the title in the catalog. For a single source, a vault is more than you need: see [`retail_star_schema`](../../../data_transformation/retail_star_schema).

## The model

[`composition.yaml`](composition.yaml) declares it, with no SQL: the keys that each raw table has, how they relate, and the columns to keep. Debussy writes the SQL of the 27 tables. To read it, from the root of the repository:

```bash
debussy plan examples/sakila_company/data_transformation/sakila_data_vault/composition.yaml \
  --env examples/sakila_company/environment.yaml --format sql
```

[Data vaults](../../../../docs/local.md#data-vaults) explains each key of the YAML.

- A **hub** has the keys of one thing, from every system that has them.
- A **link** has the keys of things that relate. `link_payment_rental` joins the billing to the stores. `is_current` marks what a key has now, such as the address of a customer who moved.
- A **satellite** has every version of what one system says about a key. The customer has two, `sat_customer_crm` and `sat_customer_store`: the vault keeps both, and the star schema chooses.
- `ref_city` and `ref_country` are reference tables: the cities and countries as they are now, with no history.

```mermaid
erDiagram
  hub_film ||--o{ link_film_actor : ""
  hub_actor ||--o{ link_film_actor : ""
  hub_film ||--o{ link_film_category : ""
  hub_category ||--o{ link_film_category : ""
  hub_film ||--o{ link_inventory : ""
  hub_inventory ||--o{ link_inventory : ""
  hub_store ||--o{ link_inventory : ""
  hub_store ||--o{ link_store_address : ""
  hub_address ||--o{ link_store_address : ""
  hub_address ||--o{ link_customer_address : ""
  hub_customer ||--o{ link_customer_address : ""
  hub_inventory ||--o{ link_rental : ""
  hub_customer ||--o{ link_rental : ""
  hub_rental ||--o{ link_rental : ""
  hub_rental ||--o{ link_payment_rental : ""
  hub_payment ||--o{ link_payment_rental : ""
  hub_payment ||--o{ link_payment : ""
  hub_customer ||--o{ link_payment : ""
  hub_film ||--o{ sat_film : "catalog"
  hub_actor ||--o{ sat_actor : "catalog"
  hub_category ||--o{ sat_category : "catalog"
  hub_address ||--o{ sat_address : "stores"
  hub_customer ||--o{ sat_customer_crm : "CRM"
  hub_customer ||--o{ sat_customer_store : "stores"
  hub_rental ||--o{ sat_rental : "stores"
  hub_payment ||--o{ sat_payment : "billing"
  ref_city ||--o{ sat_address : ""
  ref_country ||--o{ ref_city : ""
```

In the warehouse, the names begin with `sakila_`, such as `sakila_hub_film`. The staff and the languages stay in the raw tables: add them the same way.

## Run it with no database

[`raw_sample.sql`](raw_sample.sql) has a few rows of the raw tables. It replaces the ones in the warehouse of the project, if you ran it before. From the root of the repository:

```bash
pip install -e ".[nocloud]"
cd examples/sakila_company

mkdir -p .debussy/local/data
python -c "import duckdb, sys; duckdb.connect(sys.argv[1]).execute(open(sys.argv[2]).read())" \
  .debussy/local/data/warehouse.duckdb data_transformation/sakila_data_vault/raw_sample.sql

debussy run data_transformation/sakila_data_vault/composition.yaml --local
debussy run data_transformation/sakila_star_schema/composition.yaml --local

python -c "import duckdb; print(duckdb.connect('.debussy/local/data/warehouse.duckdb').sql('SELECT customer_id, email, emails_differ, country FROM debussy_refined.sakila_dim_customer ORDER BY 1'))"
```

The rows show what a vault is for:

- **Two systems disagree**: customer 1 has one email in the CRM and another in the stores. The dimension has the one of the CRM, and `emails_differ` marks the row.
- **One system is late**: customer 3 is not in the CRM yet, so the dimension has what the stores say, and film 4 is in a store but not in the catalog, so it has no title.
- **History**: the price of film 1 changed, and `sat_film` has both.

## Run it with the databases

[`sakila_company`](../../README.md) fills the three databases, ingests them and runs both pipelines, day by day. The Spark ingestions of [MySQL](../../../data_ingestion/mysql_sakila_ingestion), [PostgreSQL](../../../data_ingestion/postgresql_sakila_ingestion) and [SQL Server](../../../data_ingestion/mssql_sakila_ingestion) load the same raw tables from the published sakila databases, where every customer is the same in both systems. From MySQL, run the daily, the hourly and the 15-minute one: the rentals are in the last.

## How this vault is made

- **It is built again on every run**, since a `data_vault` replaces its tables. The history comes from the raw tables, which keep every version of a row: keep them, or the vault loses it.
- **The keys are the ones of the databases, not hashes of them**, so that the SQL suits every warehouse. This works because the three systems number a customer or a film alike. When yours do not, use the key that both know, such as a document or a code, or keep the key of each system and join them with a same-as link, a table that says which two are the same.
- `load_date` is when the ingestion ran, and `record_source` the raw table.
- **The two pipelines do not wait for each other**: schedule the vault for after the ingestions end, and the star for after the vault.
