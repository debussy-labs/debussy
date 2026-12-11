"""Create the example's film_actor table in an Ingres database, with the
connection of the pipeline (``INGRES_SAKILA_CONNECTION``, see README.md):

    python examples/data_ingestion/ingres_sakila_ingestion/create_source.py

It drops the table first, so it can run again.
"""

import json
import os
from pathlib import Path

from debussy.provider.platform.actian.connection import connect

settings = json.loads(os.environ["INGRES_SAKILA_CONNECTION"])
script = (Path(__file__).parent / "sakila.sql").read_text()
statements = [
    "\n".join(line for line in part.splitlines() if not line.startswith("--"))
    for part in script.split(";")
]
connection = connect(settings, "sakila")
cursor = connection.cursor()
try:
    cursor.execute("DROP TABLE film_actor")
except Exception:
    connection.rollback()
for statement in statements:
    if statement.strip():
        cursor.execute(statement)
connection.commit()
cursor.execute("SELECT count(*) FROM film_actor")
print(cursor.fetchone()[0], "rows in film_actor")
connection.close()
