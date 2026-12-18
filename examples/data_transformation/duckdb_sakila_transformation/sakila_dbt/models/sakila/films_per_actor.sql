select
    actor_id,
    count(distinct film_id) as films,
    cast('{{ var("logical_date") }}' as timestamp) as logical_date
from {{ source('sakila', 'sqlite_sakila_film_actor') }}
group by actor_id
