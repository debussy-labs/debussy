"""The configurations of the data transformations, with dbt and with SQL alone."""

import dataclasses
import logging
import os
import re
from dataclasses import dataclass
from pathlib import Path

from debussy.core.config.composition import ConfigComposition
from debussy.core.config.shape import YamlShape, load_yaml
from debussy.core.contracts.table import TimePartitioning, data_partitioning_factory
from debussy.core.deprecation import deprecated
from debussy.pipeline.data_transformation.dependencies import (
    movement_dependencies,
    tables_without_schema,
)
from debussy.pipeline.data_transformation.movement_parameters import (
    DbtMovementParameters,
    DbtParameters,
    SqlMovementParameters,
)

log = logging.getLogger(__name__)


class ConfigDbtTransformation(ConfigComposition):
    """A ``dbt_transformation`` pipeline, one movement per dbt project."""

    yaml_shape = YamlShape(movements_key="transformation_parameters")

    @classmethod
    def load_from_file(cls, composition_config_file_path, env_file_path):
        config, movements = load_yaml(
            composition_config_file_path, env_file_path, cls.yaml_shape
        )
        config["movements_parameters"] = [
            DbtMovementParameters(
                name=parameters["name"],
                dbt_run_parameters=DbtParameters(**parameters["dbt_run_parameters"]),
            )
            for parameters in movements
        ]
        return cls(**config)


def __getattr__(name: str):
    if name == "ConfigTransformComposition":
        deprecated(
            "ConfigTransformComposition is deprecated: use ConfigDbtTransformation."
            " It works until Debussy 3.0."
        )
        return ConfigDbtTransformation
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


@dataclass(frozen=True)
class ConfigSqlTransformation(ConfigComposition):
    """A ``sql_transformation`` pipeline, one movement per table."""

    yaml_shape = YamlShape()

    movements_parameters: list[SqlMovementParameters]

    def __post_init__(self):
        if not self.movements_parameters:
            raise ValueError("movements must have at least one table")
        dependencies = self.dependencies()
        if self.pipeline.split_by_movement and any(dependencies.values()):
            raise ValueError(
                "pipeline.split_by_movement: true is not for movements that depend on "
                "each other: separate workflows cannot wait for each other"
            )
        for movement, table in tables_without_schema(
            self.movements_parameters, self.environment.catalog
        ):
            log.warning(
                "%s: movement %s names a table without its schema. If it is %s, which "
                "this pipeline writes, name it so, or the movement may run before it.",
                self.pipeline.id,
                movement,
                table,
            )

    def dependencies(self) -> dict[str, list[str]]:
        """Each movement, in the order they run -> the ones it runs after."""
        return movement_dependencies(
            self.movements_parameters, self.environment.catalog
        )

    @classmethod
    def load_from_file(cls, composition_config_file_path, env_file_path):
        config, movements = load_yaml(
            composition_config_file_path, env_file_path, cls.yaml_shape
        )
        folder = Path(composition_config_file_path).parent
        try:
            _check_keys(config, {item.name for item in dataclasses.fields(cls)})
            config["movements_parameters"] = [
                _sql_movement(movement, folder) for movement in movements or []
            ]
            return cls(**config)
        except ValueError as error:
            raise ValueError(f"{composition_config_file_path}: {error}") from None


#: The keys of a movement of a ``sql_transformation``.
_SQL_MOVEMENT_KEYS = {
    "name",
    "query",
    "query_file",
    "destination_table",
    "partitioning",
    "depends_on",
}


def _check_keys(values: dict, valid: set[str]) -> None:
    unknown = sorted(set(values) - valid)
    if unknown:
        raise ValueError(f"unknown keys {', '.join(unknown)}")


def _sql_movement(movement: dict, folder: Path) -> SqlMovementParameters:
    """The movement as the YAML declares it, with the SQL of its ``query_file``."""
    if not isinstance(movement, dict):
        raise ValueError("Every movement must be a mapping")
    values = dict(movement)
    where = f"Movement {values.get('name')}"
    try:
        _check_keys(values, _SQL_MOVEMENT_KEYS)
        query_file = values.pop("query_file", None)
        if (query_file is None) == (values.get("query") is None):
            raise ValueError("give a query or a query_file")
        if query_file is not None:
            values["query"] = _read_query(folder / query_file)
        partitioning = values.pop("partitioning", None)
        if partitioning is not None:
            values["partitioning"] = _partitioning(partitioning)
    except ValueError as error:
        raise ValueError(f"{where}: {error}") from None
    return SqlMovementParameters(
        name=values.pop("name", None),
        destination_table=values.pop("destination_table", None),
        **values,
    )


def _partitioning(partitioning) -> TimePartitioning:
    """The partitioning, with the keys it has in a table definition."""
    try:
        return data_partitioning_factory(dict(partitioning))
    except (KeyError, TypeError, AttributeError, ValueError):
        raise ValueError(
            "partitioning must be {type: time, field: <column>, granularity: DAY}, "
            "with HOUR, DAY, MONTH or YEAR"
        ) from None


#: ``${VARIABLE}``, or ``${VARIABLE|default}``, as in a pipeline YAML file.
_VARIABLE = re.compile(r"\$\{(?P<name>[^}|]+)(?:\|(?P<default>[^}]*))?\}")


def _read_query(path: Path) -> str:
    """The SQL of a file, with the values of its ``${VARIABLE}``."""

    def value(match: re.Match) -> str:
        found = os.environ.get(match["name"], match["default"])
        if found is None:
            raise ValueError(f"{path}: the variable {match['name']} is not defined")
        return found

    try:
        text = path.read_text(encoding="utf-8-sig")
    except (OSError, UnicodeDecodeError) as error:
        raise ValueError(f"cannot read query_file {path}: {error}") from None
    return _VARIABLE.sub(value, text)
