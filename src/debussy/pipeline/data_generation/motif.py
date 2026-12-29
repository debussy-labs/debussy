"""The motifs of a data generation: the tables, and the rows of each one."""

from debussy.core.contracts.actions import synthetic
from debussy.core.contracts.tasks import TaskSpec
from debussy.core.model.motif import MotifBase
from debussy.pipeline.data_generation.config import ConfigSyntheticToRdbms


class _SyntheticMotif(MotifBase):
    group_tasks = False
    config: ConfigSyntheticToRdbms

    def target_params(self) -> dict:
        """The params every ``synthetic.*`` action takes."""
        target = self.config.target
        return {
            "target_type": target.type,
            "connection": target.connection,
            "database": target.name,
            "storage_conn_id": self.config.environment.warehouse_connection_id,
        }


class PrepareTargetMotif(_SyntheticMotif):
    """Create the tables of ``movements`` (``synthetic.prepare_target``).

    It also empties them in a run with the parameter ``reset=true``.
    """

    def __init__(self, movements: list[dict], name=None):
        self.movements = movements
        super().__init__(name=name)

    def tasks(self):
        return [
            TaskSpec(
                name="prepare_target",
                action=synthetic.PREPARE_TARGET,
                params={
                    **self.target_params(),
                    "movements": self.movements,
                    "reset": "{{ params.get('reset', false) }}",
                },
                templated=frozenset({"reset"}),
            )
        ]


class GenerateDataMotif(_SyntheticMotif):
    """Write the rows of ``movement`` in the data interval (``synthetic.generate``)."""

    def __init__(self, movement: str, name=None):
        self.movement = movement
        super().__init__(name=name)

    def tasks(self):
        config = self.config
        return [
            TaskSpec(
                name="generate_data",
                action=synthetic.GENERATE,
                params={
                    **self.target_params(),
                    "movement": self.movement,
                    "movements": config.movements_of(self.movement),
                    "seed": config.generator.seed,
                    "locale": config.generator.locale,
                    "start_date": config.pipeline.start_date.isoformat(),
                    "timezone": config.pipeline.timezone or "UTC",
                    "data_interval_start": "{{ data_interval_start.isoformat() }}",
                    "data_interval_end": "{{ data_interval_end.isoformat() }}",
                },
                templated=frozenset({"data_interval_start", "data_interval_end"}),
            )
        ]
