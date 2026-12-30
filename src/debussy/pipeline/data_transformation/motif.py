"""The motifs of the data transformations: ``dbt run``, and a query into a table."""

from dataclasses import asdict

from debussy.core.contracts.actions import dbt, warehouse
from debussy.core.contracts.tasks import TaskSpec
from debussy.core.model.motif import MotifBase
from debussy.pipeline.data_transformation.movement_parameters import (
    DbtParameters,
    SqlMovementParameters,
)


class DbtRunMotif(MotifBase):
    group_tasks = False

    def __init__(self, dbt_run_parameters: DbtParameters, movement_name, name=None):
        self.dbt_run_parameters = dbt_run_parameters
        self.movement_name = movement_name
        super().__init__(name=name)

    def setup(self): ...

    def tasks(self):
        parameters = self.dbt_run_parameters
        return [
            TaskSpec(
                name="dbt_run",
                action=dbt.RUN,
                params={
                    "project_name": self.movement_name,
                    "connection_id": self.config.environment.warehouse_connection_id,
                    "dir": parameters.dir,
                    "profiles_dir": parameters.profiles_dir,
                    "target": parameters.target,
                    "vars": parameters.vars,
                    "models": parameters.models,
                    "exclude": parameters.exclude,
                    "select": parameters.select,
                    "dbt_bin": parameters.dbt_bin,
                    "verbose": parameters.verbose,
                    "warn_error": parameters.warn_error,
                    "full_refresh": parameters.full_refresh,
                    "data": parameters.data,
                    "schema": parameters.schema,
                },
                templated=frozenset({"vars"}),
            )
        ]


class SqlRunMotif(MotifBase):
    """Write the rows of the movement's ``SELECT`` to its table (``warehouse.query``).

    It replaces the table, or the partition of the run's logical date.
    """

    group_tasks = False

    def __init__(self, movement_parameters: SqlMovementParameters, name=None):
        self.movement_parameters = movement_parameters
        super().__init__(name=name)

    def setup(self): ...

    def tasks(self):
        parameters = self.movement_parameters
        environment = self.config.environment
        table = parameters.destination_table
        if table.count(".") == 1:
            table = f"{environment.catalog}.{table}"
        partitioning = parameters.partitioning
        return [
            TaskSpec(
                name="run_query",
                action=warehouse.QUERY,
                params={
                    "sql": parameters.query,
                    "destination_table": table,
                    "write_mode": "truncate",
                    "create_mode": "if_needed",
                    "partitioning": asdict(partitioning) if partitioning else None,
                    "partition": (
                        warehouse.logical_date_partition(partitioning.type)
                        if partitioning
                        else None
                    ),
                    "connection_id": environment.warehouse_connection_id,
                },
                templated=frozenset({"sql", "partition"}),
            )
        ]
