"""The composition of the ``synthetic_to_rdbms`` pipelines."""

from debussy.core.model.composition import CompositionBase
from debussy.pipeline.data_generation.config import (
    ConfigSyntheticToRdbms,
    DataGenerationMovementParameters,
)
from debussy.pipeline.data_generation.motif import GenerateDataMotif, PrepareTargetMotif
from debussy.pipeline.data_generation.movement import (
    DataGenerationMovement,
    PrepareTargetMovement,
)
from debussy.pipeline.data_generation.phrase import (
    GenerateDataPhrase,
    PrepareTargetPhrase,
)


class SyntheticToRdbmsComposition(CompositionBase):
    """Create the tables, then write the rows of each one after the tables it references.

    Tables with no relation between them are written at the same time.
    """

    config: ConfigSyntheticToRdbms

    def auto_play(self):
        return self.play(self.data_generation_movement_builder)

    def data_generation_movement_builder(
        self, movement_parameters: DataGenerationMovementParameters
    ) -> DataGenerationMovement:
        name = movement_parameters.name
        return DataGenerationMovement(
            name=f"DataGenerationMovement_{name}",
            generate_data_phrase=GenerateDataPhrase(GenerateDataMotif(name)),
        )

    def prepare_target_movement(self, movements: list[dict]) -> PrepareTargetMovement:
        """The movement that creates the tables of ``movements``."""
        return PrepareTargetMovement(PrepareTargetPhrase(PrepareTargetMotif(movements)))

    def build(self, movement_builder):
        """Build one workflow, whose movements follow the foreign keys."""
        parameters = self.config.movements_parameters
        return self._workflow(self.config.pipeline.id, parameters, movement_builder)

    def build_multi_dag(self, movement_builder) -> list:
        """Build one workflow per table, each with the creation of its table."""
        return [
            self._workflow(
                f"{self.config.pipeline.id}.{parameters.name}",
                [parameters],
                movement_builder,
            )
            for parameters in self.config.movements_parameters
        ]

    def _workflow(
        self,
        workflow_id: str,
        movements: list[DataGenerationMovementParameters],
        movement_builder,
    ):
        workflow_dag = self.workflow_service.workflow_dag(
            dag_id=workflow_id, pipeline=self.config.pipeline
        )
        prepare = self.prepare_target_movement([m.table for m in movements])
        first = prepare.build(workflow_dag)
        by_name = {movement.name: movement for movement in movements}
        built = {}
        for name, table in self.config.tables().items():
            if name not in by_name:
                continue
            built[name] = movement_builder(by_name[name]).build(workflow_dag)
            for upstream in [built[parent] for parent in sorted(table.parents)] or [
                first
            ]:
                self.workflow_service.chain_tasks(upstream, built[name])
        return workflow_dag
