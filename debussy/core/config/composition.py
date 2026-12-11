"""The config every composition has: its movements, environment and
``pipeline`` section."""

from abc import ABCMeta
from dataclasses import dataclass
from typing import TypeVar

from debussy.core.config.environment import ConfigEnvironment
from debussy.core.config.pipeline import ConfigPipeline, as_pipeline
from debussy.core.deprecation import deprecated


@dataclass(frozen=True)
class MovementParametersBase:
    name: str


MovementParametersType = TypeVar("MovementParametersType", bound=MovementParametersBase)


class _ConfigMeta(ABCMeta):
    """Takes the deprecated ``dag_parameters=`` keyword of every config
    class as ``pipeline=``."""

    def __call__(cls, *args, **kwargs):
        if "dag_parameters" in kwargs:
            if "pipeline" in kwargs:
                raise TypeError("Pass pipeline only: dag_parameters is its old name")
            deprecated(
                "dag_parameters= is deprecated: pass pipeline=ConfigPipeline(...)."
                " It works until Debussy 3.0."
            )
            kwargs["pipeline"] = kwargs.pop("dag_parameters")
        if "pipeline" in kwargs:
            kwargs["pipeline"] = as_pipeline(kwargs["pipeline"])
        return super().__call__(*args, **kwargs)


@dataclass(frozen=True)
class ConfigComposition(metaclass=_ConfigMeta):
    name: str
    description: str
    movements_parameters: list[MovementParametersBase]
    environment: ConfigEnvironment
    pipeline: ConfigPipeline

    @property
    def dag_parameters(self):
        """Deprecated: the old DAG arguments, ``dag_id`` included. Read
        ``pipeline`` instead."""
        from debussy.core.config.dag_parameters import ConfigDagParameters

        deprecated("config.dag_parameters is deprecated: read config.pipeline.")
        pipeline = self.pipeline
        values = {"dag_id": pipeline.id, **pipeline.neutral()}
        values.pop("id")
        return ConfigDagParameters(**values, **pipeline.options("airflow"))

    def load_from_file(cls, composition_config_file_path, env_file_path):
        raise NotImplementedError()
