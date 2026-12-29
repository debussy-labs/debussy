"""The compositions of the data transformations, with dbt and with SQL alone."""

from typing import cast

from debussy.core.lifecycle import EndPhrase, StartPhrase
from debussy.core.model.composition import CompositionBase
from debussy.pipeline.data_transformation.config import ConfigSqlTransformation
from debussy.pipeline.data_transformation.motif import DbtRunMotif, SqlRunMotif
from debussy.pipeline.data_transformation.movement import (
    TransformationMovement,
)
from debussy.pipeline.data_transformation.movement_parameters import (
    DbtMovementParameters,
    DbtParameters,
    SqlMovementParameters,
)
from debussy.pipeline.data_transformation.phrase import (
    WarehouseTransformationPhrase,
)


def _movement(
    phrase: WarehouseTransformationPhrase, name: str | None = None
) -> TransformationMovement:
    """The movement of one transformation, between its start and its end."""
    movement = TransformationMovement(
        name=name,
        start_phrase=StartPhrase(),
        data_warehouse_transformation_phrase=phrase,
        end_phrase=EndPhrase(),
    )
    movement.setup()
    return movement


class DbtTransformationComposition(CompositionBase):
    def auto_play(self):
        return self.play(self.dbt_transformation_builder)

    def dbt_transformation_builder(
        self, movement_parameters: DbtMovementParameters
    ) -> TransformationMovement:
        data_warehouse_transformation_phrase = (
            self.data_warehouse_transformation_phrase(
                dbt_run_parameters=movement_parameters.dbt_run_parameters,
                movement_name=movement_parameters.name,
            )
        )
        return _movement(data_warehouse_transformation_phrase)

    def data_warehouse_transformation_phrase(
        self, dbt_run_parameters: DbtParameters, movement_name
    ):
        dbt_run_motif = DbtRunMotif(
            dbt_run_parameters=dbt_run_parameters, movement_name=movement_name
        )

        transform_phrase = WarehouseTransformationPhrase(
            run_transformation_motif=dbt_run_motif
        )
        return transform_phrase


class SqlTransformationComposition(CompositionBase):
    """Write one table per movement, each after the tables its SQL reads.

    Movements with no dependency between them may run at the same time.
    """

    def auto_play(self):
        return self.play(self.sql_transformation_builder)

    def sql_transformation_builder(
        self, movement_parameters: SqlMovementParameters
    ) -> TransformationMovement:
        """The movement that writes the table of ``movement_parameters``."""
        return _movement(
            WarehouseTransformationPhrase(SqlRunMotif(movement_parameters)),
            name=f"TransformationMovement_{movement_parameters.name}",
        )

    def build(self, movement_builder):
        """Build one workflow, whose movements follow their dependencies."""
        config = cast(ConfigSqlTransformation, self.config)
        pipeline = config.pipeline
        workflow_dag = self.workflow_service.workflow_dag(
            dag_id=pipeline.id, pipeline=pipeline
        )
        parameters = {
            movement.name: movement for movement in config.movements_parameters
        }
        built = {}
        for name, upstream in config.dependencies().items():
            built[name] = movement_builder(parameters[name]).build(workflow_dag)
            for other in upstream:
                self.workflow_service.chain_tasks(built[other], built[name])
        return workflow_dag
