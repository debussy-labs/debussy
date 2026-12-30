#!/usr/bin/env bash
# Runs the nine pipelines for one day, in order. The days run one after the other, from
# 2026-01-01:
#
#   ./run_day.sh 2026-01-01
#   ./run_day.sh 2026-01-02
#
# The databases are the ones of docker-compose.yaml, with its SAKILA_PASSWORD. For others,
# set the connection variables that README.md lists.
set -euo pipefail
cd "$(dirname "$0")"

day=${1:?give a day, such as 2026-01-01}
next=$(python -c "import datetime, sys; print(datetime.date.fromisoformat(sys.argv[1]) + datetime.timedelta(1))" "$day")

# connection <SYSTEM> <port> <user>: keeps the connections that are already set.
connection() {
  local write="SAKILA_$1_WRITE_CONNECTION" read="SAKILA_$1_CONNECTION"
  if [ -z "${!write:-}" ]; then
    local value
    value=$(printf '{"host": "127.0.0.1", "port": %s, "user": "%s", "password": "%s", "database": "sakila"}' \
      "$2" "$3" "${SAKILA_PASSWORD:?the password of docker-compose.yaml}")
    export "$write=$value"
  fi
  if [ -z "${!read:-}" ]; then export "$read=${!write}"; fi
}
connection STORE 3306 root
connection CATALOG 5432 postgres
connection CRM 1433 sa

for pipeline in \
  data_generation/sakila_{store,catalog,crm}_generation \
  data_ingestion/sakila_{store,catalog,crm}_ingestion \
  data_transformation/sakila_data_vault \
  data_transformation/sakila_star_schema \
  reverse_etl/sakila_crm_reverse_etl; do
  echo "== $day $pipeline"
  debussy run "$pipeline/composition.yaml" --env environment.yaml --logical-date "$day" \
    --data-interval-start "$day" --data-interval-end "$next"
done
