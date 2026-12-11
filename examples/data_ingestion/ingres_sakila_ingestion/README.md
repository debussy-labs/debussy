# Ingres ingestion, with no cloud

An RDBMS ingestion pipeline whose source is an Ingres database (`source.type:
ingres`; the same driver and SQL reach Actian X, Vector and the Actian Data
Platform). `composition.yaml` extracts with the pandas engine, over ODBC or
JDBC; `composition_spark.yaml` is the same pipeline with the Spark engine,
over JDBC. With `--local`, the raw vault is a local folder and the warehouse
a DuckDB file, as in [the SQLite example](../sqlite_sakila_ingestion).

## The source

Any Ingres database you can reach works. With Docker, the `actian/ingres`
image needs a license key file (`license.xml`) and your acceptance of its
license agreement (see [the image's page](https://hub.docker.com/r/actian/ingres)):

```bash
docker run -d --name ingres -h ingres -p 21064:21064 -p 21071:21071 \
  -e STANDALONE_DOCKER=true -e LICENSE_AGREEMENT_ACCEPTED=true \
  -v /path/to/license-folder:/Secrets/license \
  actian/ingres /usr/local/bin/init_bootstrap.sh
docker exec -it ingres bash -lc "createdb sakila"
```

The image runs on amd64; Docker Desktop on Apple Silicon emulates it.

## The connection

A JSON object in `INGRES_SAKILA_CONNECTION` (`debussy.provider.platform.actian.connection`
lists its keys). Two drivers can read it:

- ODBC needs `pip install -e ".[actian]"` (pyodbc) and the Actian Client's ODBC
  driver. On macOS the client is x86_64 only, so on Apple Silicon it needs an
  x86_64 Python under Rosetta.
- JDBC needs Java 17 or 21 and `pip install -e ".[actian-jdbc]"` (JPype). The
  first run downloads the `iijdbc` jar from Maven Central. Nothing else to
  install, on any machine.

Without a `driver` key, the run uses ODBC when it is installed here, else JDBC,
and logs a warning saying why ODBC was skipped. `"driver": "odbc"` or
`"driver": "jdbc"` forces one.

```bash
export INGRES_SAKILA_CONNECTION='{"host": "localhost", "port": 21064, "jdbc_port": 21071, "user": "ingres", "password": "...", "database": "sakila"}'
python examples/data_ingestion/ingres_sakila_ingestion/create_source.py
```

`create_source.py` creates `film_actor` with six rows (`sakila.sql`), through
the same connection the pipeline uses.

## Run it

```bash
pip install -e ".[nocloud,actian-jdbc]"
debussy run examples/data_ingestion/ingres_sakila_ingestion/composition.yaml \
  --logical-date 2006-02-15 --data-interval-end 2006-02-16 --local
python -c "import duckdb; print(duckdb.connect('.debussy/local/data/warehouse.duckdb').sql('FROM debussy_raw.ingres_sakila_film_actor'))"
```

The table gets the five rows of 2006-02-15.

## With Spark

`composition_spark.yaml` reads over JDBC with the Spark job; the driver comes
from `engine.packages` (`com.ingres.jdbc:iijdbc`), so it needs neither JPype
nor the client, only Java and the `spark` extra:

```bash
pip install -e ".[nocloud,spark]"
debussy run examples/data_ingestion/ingres_sakila_ingestion/composition_spark.yaml \
  --logical-date 2006-02-15 --data-interval-end 2006-02-16 --local
```

The job reads `host`, `jdbc_port` and `jdbc_options` from the connection. For
the Actian Data Platform, add `"jdbc_options": ";encryption=on"` and use the
ports of its connection page.
