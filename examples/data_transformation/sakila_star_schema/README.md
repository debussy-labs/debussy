# A star schema from a data vault

The dimensions and the fact of sakila, in the refined dataset. The only source is the vault that [`sakila_data_vault`](../sakila_data_vault) writes: its [README](../sakila_data_vault/README.md) explains both pipelines and runs them.

| Table | One row for each |
| --- | --- |
| `sakila_dim_film` | film, with its category |
| `sakila_dim_store` | store, with its address |
| `sakila_fact_rental` | rental, with its film and store |

A satellite keeps every version, and these tables read the last one. For a dimension with its history, read every version of the satellite, and end each one where the next begins, with `LEAD(load_date) OVER (PARTITION BY film_id ORDER BY load_date)`.
