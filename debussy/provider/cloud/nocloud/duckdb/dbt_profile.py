"""DuckDB targets of a dbt profiles file on a local run (the dbt-duckdb adapter).

A target with no ``path`` gets the warehouse file of the run
(``DEBUSSY__NOCLOUD__WAREHOUSE``, else the local home's
``data/warehouse.duckdb``), as an absolute path, since dbt runs in the
project's folder. Debussy opens and closes the file in each of its own tasks,
so it is free when dbt opens it.

dbt-duckdb names the database after the file (``warehouse`` for
``warehouse.duckdb``), not after the environment's catalog: models name
tables by ``schema.table``.
"""

from debussy.provider.cloud.nocloud import default_warehouse_path, warehouse_path


def local_target(target: dict, connection_id: str | None) -> dict | None:
    """``target`` with the warehouse file, or ``None`` when it names one."""
    if target.get("path"):
        return None
    path = warehouse_path() or default_warehouse_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    return {**target, "path": str(path.resolve())}
