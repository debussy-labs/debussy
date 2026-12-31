# A star schema from a data vault

The dimensions and the facts of sakila, in the refined dataset, as a `dimensional_model`: [`composition.yaml`](composition.yaml) names their columns and the links to follow, and Debussy writes the SQL ([Dimensional models](../../../../docs/local.md#dimensional-models)). The only source is the vault that [`sakila_data_vault`](../sakila_data_vault) writes: its [README](../sakila_data_vault/README.md) explains both pipelines and runs them.

| Table | One row for each |
| --- | --- |
| `sakila_dim_film` | film, with its category |
| `sakila_dim_store` | store, with its address, city and country |
| `sakila_dim_customer` | customer: what the CRM says, else what the stores say |
| `sakila_fact_rental` | rental, with its customer, film and store |
| `sakila_fact_payment` | payment, with its amount and the customer, film and store |

The revenue of each category in each country, for example:

```sql
SELECT f.category, s.country, SUM(p.amount) AS revenue
FROM debussy_refined.sakila_fact_payment p
JOIN debussy_refined.sakila_dim_film f ON f.film_id = p.film_id
JOIN debussy_refined.sakila_dim_store s ON s.store_id = p.store_id
GROUP BY f.category, s.country
```

The actors are in the vault and not here: a vault keeps what the sources have, and each star schema takes what it needs.

A satellite keeps every version, and these tables read the last one. A key that no source describes yet, such as a film that a store has and the catalog does not, has a row with `is_inferred` true. For a dimension with its history, write a `sql_transformation`: read every version of the satellite, and end each one where the next begins, with `LEAD(load_date) OVER (PARTITION BY film_id ORDER BY version_number)`.
