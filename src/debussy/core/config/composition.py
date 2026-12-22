"""The config every composition has.

It holds its movements, environment and ``pipeline`` section.
"""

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
    """Normalize the keywords of every config class.

    It takes the deprecated ``dag_parameters=`` keyword as ``pipeline=``, the YAML's
    shared names (``movements=``, ``engine=``, ``source=``, see
    ``debussy.core.config.shape``) as the class's own fields, and the description from
    ``pipeline`` when none is given.
    """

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
        shape = getattr(cls, "yaml_shape", None)
        if shape is not None:
            _shared_keywords(cls.__name__, shape, kwargs)
        if "description" not in kwargs and not args and kwargs.get("pipeline"):
            kwargs["description"] = kwargs["pipeline"].description or ""
        return super().__call__(*args, **kwargs)


def _shared_keywords(class_name: str, shape, kwargs: dict) -> None:
    """Take the YAML's shared names as keywords.

    They are ``movements=``, ``engine=`` and ``source=``.
    """
    from debussy.core.config import shape as shapes

    def one(new: str, old: str) -> None:
        if old in kwargs:
            raise TypeError(f"{class_name}: pass {new} or {old}, not both")

    if shapes.MOVEMENTS_KEY in kwargs:
        one(shapes.MOVEMENTS_KEY, shape.python_movements_key)
        kwargs[shape.python_movements_key] = kwargs.pop(shapes.MOVEMENTS_KEY)
    if shapes.ENGINE_KEY in kwargs:
        if shape.engine_key is None:
            raise TypeError(f"{class_name} has no engine")
        fields = shapes.engine_fields(kwargs.pop(shapes.ENGINE_KEY), shape)
        for field in (shape.engine_key, *fields):
            one(shapes.ENGINE_KEY, field)
        kwargs.update(fields)
    if shapes.SOURCE_KEY in kwargs:
        if not shape.source_keys:
            raise TypeError(f"{class_name} has no source")
        fields = shapes.source_fields(kwargs.pop(shapes.SOURCE_KEY), shape.source_keys)
        for field in fields:
            one(shapes.SOURCE_KEY, field)
        kwargs.update(fields)


@dataclass(frozen=True)
class ConfigComposition(metaclass=_ConfigMeta):
    name: str
    description: str
    movements_parameters: list[MovementParametersBase]
    environment: ConfigEnvironment
    pipeline: ConfigPipeline

    @property
    def dag_parameters(self):
        """Deprecated: the old DAG arguments, ``dag_id`` included.

        Read ``pipeline`` instead.
        """
        from debussy.core.config.dag_parameters import ConfigDagParameters

        deprecated("config.dag_parameters is deprecated: read config.pipeline.")
        pipeline = self.pipeline
        values = {"dag_id": pipeline.id, **pipeline.neutral()}
        values.pop("id")
        return ConfigDagParameters(**values, **pipeline.options("airflow"))

    @classmethod
    def load_from_file(cls, composition_config_file_path, env_file_path):
        raise NotImplementedError()
