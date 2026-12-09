"""The config every composition has: its movements, environment and DAG
parameters."""

from abc import ABC
from dataclasses import dataclass
from typing import TypeVar

from debussy.core.config.dag_parameters import ConfigDagParameters
from debussy.core.config.environment.environment import ConfigEnvironment


@dataclass(frozen=True)
class MovementParametersBase:
    name: str


MovementParametersType = TypeVar("MovementParametersType", bound=MovementParametersBase)


@dataclass(frozen=True)
class ConfigComposition(ABC):
    name: str
    description: str
    movements_parameters: list[MovementParametersBase]
    environment: ConfigEnvironment
    dag_parameters: ConfigDagParameters

    def load_from_file(cls, composition_config_file_path, env_file_path):
        raise NotImplementedError()
