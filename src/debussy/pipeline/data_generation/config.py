"""The configuration of a ``synthetic_to_rdbms`` pipeline.

``docs/schemas/synthetic_to_rdbms.schema.json`` publishes the shape of its YAML. Here is
what validates a pipeline and writes the errors; the tests keep the two in step.
"""

import dataclasses
from dataclasses import dataclass, field
from importlib.util import find_spec
from typing import Any

from debussy.core.config.composition import ConfigComposition, MovementParametersBase
from debussy.core.config.shape import YamlShape, load_yaml
from debussy.engine.synthetic.definitions import Table, read_tables
from debussy.routing import rdbms


@dataclass(frozen=True)
class DataGenerationMovementParameters(MovementParametersBase):
    """The table of a movement, as the pipeline declares it."""

    table: dict[str, Any]


@dataclass(frozen=True)
class ConfigTarget:
    """The database the pipeline writes to.

    ``type`` is one the reverse ETL writes to (``debussy.routing.rdbms``), and ``name``
    the database used when the ``connection`` names none.
    """

    type: str
    name: str
    connection: str

    def __post_init__(self):
        for name, value in dataclasses.asdict(self).items():
            if not isinstance(value, str) or not value:
                raise ValueError(f"target.{name} must be a text")
        databases = rdbms.destinations()
        if self.type.lower() not in databases:
            raise ValueError(
                f"target.type: {self.type!r} is not one of {', '.join(sorted(databases))}"
            )
        object.__setattr__(self, "type", databases[self.type.lower()])


@dataclass(frozen=True)
class ConfigGenerator:
    """What the values follow from: the ``seed``, and the ``locale`` of the faker ones."""

    seed: int = 0
    locale: str = "en_US"

    def __post_init__(self):
        if isinstance(self.seed, bool) or not isinstance(self.seed, int):
            raise ValueError("generator.seed must be an integer")
        if self.seed < 0:
            raise ValueError("generator.seed must be 0 or more")
        if not isinstance(self.locale, str) or not self.locale:
            raise ValueError("generator.locale must be a text, such as en_US")


@dataclass(frozen=True)
class ConfigSyntheticToRdbms(ConfigComposition):
    """A pipeline that writes synthetic data to a database, one movement per table."""

    yaml_shape = YamlShape()

    movements_parameters: list[DataGenerationMovementParameters]
    target: ConfigTarget
    generator: ConfigGenerator = field(default_factory=ConfigGenerator)

    def __post_init__(self):
        pipeline = self.pipeline
        if pipeline.start_date is None:
            raise ValueError(
                "pipeline.start_date is required: the data has its history before it, "
                "and new rows from it on"
            )
        if pipeline.max_active_runs is None:
            # A run references the rows of the ones before it.
            pipeline = dataclasses.replace(pipeline, max_active_runs=1)
            object.__setattr__(self, "pipeline", pipeline)
        if not self.movements_parameters:
            raise ValueError("movements must have at least one table")
        tables = self.tables()
        if pipeline.split_by_movement and any(t.foreign_keys for t in tables.values()):
            raise ValueError(
                "pipeline.split_by_movement: true is not for movements with "
                "foreign_keys: separate workflows cannot wait for each other"
            )
        self._check_column_types(tables)
        self._check_fakes(tables)

    def tables(self) -> dict[str, Table]:
        """The tables of the movements, each after the ones it references."""
        return read_tables(m.table for m in self.movements_parameters)

    def movements_of(self, name: str) -> list[dict]:
        """The movement ``name`` and the ones it references, directly or not."""
        tables = self.tables()
        needed, pending = set(), [name]
        while pending:
            current = pending.pop()
            if current not in needed:
                needed.add(current)
                pending += tables[current].parents
        return [m.table for m in self.movements_parameters if m.name in needed]

    def _check_column_types(self, tables: dict[str, Table]) -> None:
        entry = rdbms.destination(self.target.type)
        for table in tables.values():
            for column in table.columns.values():
                try:
                    entry.column_type(column.as_contract())
                except ValueError as error:
                    raise ValueError(f"Movement {table.name}: {error}") from None

    def _check_fakes(self, tables: dict[str, Table]) -> None:
        """Check the names of Faker, when it is where the pipeline is built."""
        providers = [
            (column.options["provider"], f"Movement {table.name}, column {column.name}")
            for table in tables.values()
            for column in table.columns.values()
            if column.generator == "faker"
        ]
        if providers and find_spec("faker"):
            from debussy.engine.synthetic import fakes

            fakes.check(self.generator.locale, providers)

    @classmethod
    def load_from_file(cls, composition_config_file_path, env_file_path):
        config, movements = load_yaml(
            composition_config_file_path, env_file_path, cls.yaml_shape
        )
        unknown = sorted(set(config) - {item.name for item in dataclasses.fields(cls)})
        if unknown:
            raise ValueError(
                f"{composition_config_file_path}: unknown keys {', '.join(unknown)}"
            )
        try:
            config["target"] = _section(ConfigTarget, config.get("target"), "target")
            config["generator"] = _section(
                ConfigGenerator, config.get("generator") or {}, "generator"
            )
            config["movements_parameters"] = [
                DataGenerationMovementParameters(
                    name=movement.get("name"), table=movement
                )
                for movement in movements or []
            ]
            return cls(**config)
        except ValueError as error:
            raise ValueError(f"{composition_config_file_path}: {error}") from None


def _section(cls, value, name: str):
    """The ``value`` of the YAML key ``name`` as an object of ``cls``."""
    if not isinstance(value, dict):
        raise ValueError(f"{name} must be a mapping")
    keys = {item.name: item for item in dataclasses.fields(cls)}
    unknown = sorted(set(value) - set(keys))
    if unknown:
        raise ValueError(
            f"{name}: unknown keys {', '.join(unknown)} (valid: {', '.join(keys)})"
        )
    missing = [
        key
        for key, item in keys.items()
        if key not in value and item.default is dataclasses.MISSING
    ]
    if missing:
        raise ValueError(f"{name}: {', '.join(missing)} is required")
    return cls(**value)
