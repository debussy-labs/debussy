"""The shape every pipeline YAML file shares, and its old 1.x keys.

Every pipeline type reads the same top-level keys::

    composition_type: rdbms_ingestion
    name: sakila
    pipeline: {id: ..., description: ..., schedule: ...}
    source: {type: ..., name: sakila, connection: ...}   # ingestion only
    engine: {type: ..., ...}     # a name alone when it takes no settings
    movements: [...]

Each config class declares in a :class:`YamlShape` what it calls them
inside: its old movements key, its engine key and the source fields it has.
:func:`normalize` turns the shared keys into those names, and accepts the old
keys with a ``DebussyDeprecationWarning`` until Debussy 3.0 (``debussy
migrate`` rewrites them). Giving both forms of a key is an error.
"""

from dataclasses import dataclass
from pathlib import Path

from yaml_env_var_parser import load as yaml_load

from debussy.core.config.environment import ConfigEnvironment
from debussy.core.config.pipeline import pipeline_from_config
from debussy.core.deprecation import deprecated

# Keys of a composition YAML file that tell the loader how to build the
# pipeline. The loader reads them; the composition config classes drop them
# when they load the file.
#
# Name of the composition type, for example ``rdbms_ingestion``.
COMPOSITION_TYPE_KEY = "composition_type"
# Prefix of the ``<PREFIX>_WINDOW_START`` and ``<PREFIX>_WINDOW_END`` environment
# variables that the YAML may reference as ``${<PREFIX>_WINDOW_START}``.
ENV_PREFIX_KEY = "os_env_prefix"

LOADER_KEYS = (COMPOSITION_TYPE_KEY, ENV_PREFIX_KEY)


def drop_loader_keys(config: dict) -> dict:
    """Remove the loader keys from a loaded composition YAML, in place."""
    for key in LOADER_KEYS:
        config.pop(key, None)
    return config


MOVEMENTS_KEY = "movements"
ENGINE_KEY = "engine"
SOURCE_KEY = "source"
#: The ``source`` keys and the config fields they fill.
SOURCE_FIELDS = {
    "type": "source_type",
    "name": "source_name",
    "connection": "source_connection",
}
_UNTIL = " It works until Debussy 3.0; `debussy migrate` rewrites it."


@dataclass(frozen=True)
class YamlShape:
    """What a config class calls the shared YAML keys."""

    #: The old YAML key of the movements list, and the name the loader reads. A pipeline
    #: type newer than ``movements`` has none.
    movements_key: str = MOVEMENTS_KEY
    #: Whether the YAML lists the movements. A type that works them out has no such key.
    has_movements: bool = True
    #: The config's engine field (``extraction_engine``, ``load_engine``), or
    #: None if the pipeline type has no engine.
    engine_key: str | None = None
    #: The engines that take settings: ``engine: {type: <name>, ...}`` fills
    #: the config's ``<name>_config`` field with the other keys.
    engines_with_settings: tuple[str, ...] = ()
    #: Old YAML keys of engine settings, besides ``<name>_config``: they load,
    #: with a warning.
    old_engine_keys: tuple[str, ...] = ()
    #: The ``source`` keys the pipeline type has (keys of SOURCE_FIELDS).
    source_keys: tuple[str, ...] = ()
    #: The keyword the config class takes its movements as, in Python.
    python_movements_key: str = "movements_parameters"


def _movements(config: dict, shape: YamlShape, where: str) -> None:
    old = shape.movements_key
    if not shape.has_movements:
        if MOVEMENTS_KEY in config:
            raise ValueError(f"{where}this pipeline type has no {MOVEMENTS_KEY}")
        config[old] = []
        return
    if old == MOVEMENTS_KEY and old in config:
        return
    if MOVEMENTS_KEY in config and old in config:
        raise ValueError(f"{where}Set {MOVEMENTS_KEY} only: {old} is its old name")
    if old in config:
        deprecated(f"{where}{old} is deprecated: rename it to {MOVEMENTS_KEY}.{_UNTIL}")
    elif MOVEMENTS_KEY in config:
        config[old] = config.pop(MOVEMENTS_KEY)
    else:
        raise ValueError(f"{where}{MOVEMENTS_KEY} is required")


def engine_fields(engine, shape: YamlShape, where: str = "") -> dict:
    """The config fields of an ``engine`` value.

    They are its engine key, and ``<name>_config`` for an engine that takes settings.
    """
    if isinstance(engine, str):
        engine = {"type": engine}
    if not isinstance(engine, dict):
        raise ValueError(f"{where}{ENGINE_KEY} must be a name or a mapping")
    settings = dict(engine)
    engine_type = settings.pop("type", None)
    if not engine_type:
        raise ValueError(f"{where}{ENGINE_KEY}.type is required")
    if engine_type in shape.engines_with_settings:
        return {shape.engine_key: engine_type, f"{engine_type}_config": settings}
    if settings:
        raise ValueError(
            f"{where}the {engine_type} engine takes no settings, got "
            f"{', '.join(sorted(settings))}"
        )
    return {shape.engine_key: engine_type}


def _engine(config: dict, shape: YamlShape, where: str) -> None:
    if shape.engine_key is None:
        if ENGINE_KEY in config:
            raise ValueError(f"{where}this pipeline type has no {ENGINE_KEY}")
        return
    candidates = (
        shape.engine_key,
        *(f"{name}_config" for name in shape.engines_with_settings),
        *shape.old_engine_keys,
    )
    old_keys = [key for key in candidates if key in config]
    if ENGINE_KEY in config:
        if old_keys:
            raise ValueError(
                f"{where}Set {ENGINE_KEY} only: {', '.join(old_keys)} "
                f"{'is its old form' if len(old_keys) == 1 else 'are its old forms'}"
            )
        config.update(engine_fields(config.pop(ENGINE_KEY), shape, where))
        return
    for key in old_keys:
        deprecated(
            f"{where}{key} is deprecated: use {ENGINE_KEY} "
            f"(a name, or a mapping with its type and settings).{_UNTIL}"
        )


def source_fields(source, source_keys: tuple[str, ...], where: str = "") -> dict:
    """The config fields of a ``source`` mapping."""
    if not isinstance(source, dict):
        raise ValueError(f"{where}{SOURCE_KEY} must be a mapping")
    unknown = sorted(set(source) - set(source_keys))
    if unknown:
        raise ValueError(
            f"{where}{SOURCE_KEY}: unknown keys {', '.join(unknown)} "
            f"(valid keys: {', '.join(source_keys)})"
        )
    return {SOURCE_FIELDS[key]: value for key, value in source.items()}


def _source(config: dict, shape: YamlShape, where: str) -> None:
    if not shape.source_keys:
        if SOURCE_KEY in config:
            raise ValueError(f"{where}this pipeline type has no {SOURCE_KEY}")
        return
    renamed = {SOURCE_FIELDS[key]: f"{SOURCE_KEY}.{key}" for key in shape.source_keys}
    if "connection" in shape.source_keys:
        renamed["secret_manager_uri"] = f"{SOURCE_KEY}.connection"
    present = [key for key in renamed if key in config]
    if SOURCE_KEY in config:
        if present:
            raise ValueError(
                f"{where}Set {SOURCE_KEY} only: {', '.join(present)} "
                f"{'is' if len(present) == 1 else 'are'} its old form"
            )
        config.update(source_fields(config.pop(SOURCE_KEY), shape.source_keys, where))
        return
    for key in present:
        deprecated(f"{where}{key} is deprecated: use {renamed[key]}.{_UNTIL}")


def _description(config: dict, where: str) -> None:
    if "description" not in config:
        return
    description = config.pop("description")
    deprecated(
        f"{where}the top-level description is deprecated: it moves to "
        f"pipeline.description.{_UNTIL}"
    )
    section = config.get("pipeline", config.get("dag_parameters"))
    if isinstance(section, dict) and not section.get("description"):
        section["description"] = description


def normalize(config: dict, shape: YamlShape, source: str = "") -> dict:
    """Turn a loaded pipeline YAML's shared keys into the config class's own names.

    It works in place, and builds the ``pipeline``.
    """
    where = f"{source}: " if source else ""
    _description(config, where)
    _movements(config, shape, where)
    _engine(config, shape, where)
    _source(config, shape, where)
    config["pipeline"] = pipeline_from_config(config, source)
    config["description"] = config["pipeline"].description or ""
    return config


def load_yaml(
    composition_config_file_path,
    env_file_path,
    shape: YamlShape,
    text: str | None = None,
) -> tuple[dict, list]:
    """A pipeline YAML file as config fields, with its environment.

    The movements list stays as written (still to be turned into movement parameters).
    ``text`` is read in place of the file, when it is not saved yet.
    """
    # The environment first: it exports the DEBUSSY__ variables the YAML uses.
    environment = ConfigEnvironment.load_from_file(env_file_path)
    if text is None:
        text = Path(composition_config_file_path).read_text(encoding="utf-8")
    config = yaml_load(text)
    drop_loader_keys(config)
    normalize(config, shape, str(composition_config_file_path))
    config["environment"] = environment
    movements = config.pop(shape.movements_key)
    return config, movements
