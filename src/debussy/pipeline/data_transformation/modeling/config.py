"""The configurations of the pipelines whose SQL Debussy writes from a model."""

from abc import abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from debussy.core.config.environment import ConfigEnvironment
from debussy.core.config.shape import YamlShape, load_yaml
from debussy.pipeline.data_transformation.config import ConfigSqlTransformation
from debussy.pipeline.data_transformation.modeling import declaration, star, vault
from debussy.pipeline.data_transformation.modeling.sql import SqlWriter
from debussy.pipeline.data_transformation.modeling.star_sql import (
    StarOverTables,
    StarOverVault,
)
from debussy.pipeline.data_transformation.modeling.vault_sql import VaultSql
from debussy.pipeline.data_transformation.movement_parameters import (
    SqlMovementParameters,
)
from debussy.registry.providers import declared, local
from debussy.routing.warehouse import configured_warehouse

#: The keys that every pipeline has, once it is loaded.
_SHARED = ("name", "description", "environment", "pipeline")


def _quote() -> str:
    """The character that the warehouse has around a name (DuckDB's when none is set)."""
    name = configured_warehouse() or local().LOCAL_WAREHOUSE
    try:
        return declared("WAREHOUSE_SQL")[name]["quote"]
    except KeyError:
        raise ValueError(
            f"The warehouse {name} does not declare its quote in WAREHOUSE_SQL, which "
            "the SQL of a model needs"
        ) from None


def _begin(model: Mapping, dataset: str) -> str:
    """How the names of the tables of a model begin: its dataset and its prefix."""
    for key in ("prefix", "dataset"):
        if model.get(key) is not None:
            declaration.text(model[key], key)
    return f"{model.get('dataset') or dataset}.{model.get('prefix') or ''}"


@dataclass(frozen=True)
class _ConfigModel(ConfigSqlTransformation):
    """A pipeline whose movements come from a model: one for each of its tables."""

    yaml_shape = YamlShape(has_movements=False)

    @classmethod
    def load_from_file(cls, composition_config_file_path, env_file_path):
        config, begin, sql = cls._read(
            Path(composition_config_file_path), env_file_path
        )
        try:
            config["movements_parameters"] = [
                SqlMovementParameters(
                    name=name, query=query, destination_table=f"{begin}{name}"
                )
                for name, query in sql.tables().items()
            ]
            return cls(**config)
        except ValueError as error:
            raise ValueError(f"{composition_config_file_path}: {error}") from None

    @classmethod
    def read_model(
        cls, path: Path, env_file_path, text: str | None = None
    ) -> SqlWriter:
        """The model of the pipeline in ``path``, in what writes the SQL of its tables.

        ``text`` is read in place of the file, when it is not saved yet.
        """
        return cls._read(path, env_file_path, text)[2]

    @classmethod
    def read_named_model(cls, path: Path, env_file_path) -> tuple[str, SqlWriter]:
        """How the names of the tables of the pipeline begin, and its model."""
        return cls._read(path, env_file_path)[1:]

    @classmethod
    def _read(
        cls, path: Path, env_file_path, text: str | None = None
    ) -> tuple[dict, str, SqlWriter]:
        """The fields of the pipeline, how its tables' names begin, and its model."""
        config, _ = load_yaml(path, env_file_path, cls.yaml_shape, text)
        try:
            declaration.fields(config, "The pipeline", (), (*_SHARED, *cls._keys()))
            model = {key: config.pop(key, None) for key in cls._keys()}
            begin, sql = cls._sql(model, config["environment"], path, env_file_path)
        except ValueError as error:
            raise ValueError(f"{path}: {error}") from None
        return config, begin, sql

    @classmethod
    @abstractmethod
    def _keys(cls) -> tuple[str, ...]:
        """The keys of the YAML that declare the model."""

    @classmethod
    @abstractmethod
    def _sql(
        cls, model: dict, environment: ConfigEnvironment, path: Path, env_file_path
    ) -> tuple[str, SqlWriter]:
        """How the names of the tables begin, and what writes the SQL of each one."""


@dataclass(frozen=True)
class ConfigDataVault(_ConfigModel):
    """A ``data_vault`` pipeline: a movement for each hub, link, satellite and code."""

    @classmethod
    def _keys(cls):
        return vault.KEYS

    @classmethod
    def _sql(cls, model, environment, path, env_file_path):
        loaded = vault.DataVault.load(model, path.parent)
        sql = VaultSql(environment.raw_dataset, _quote(), loaded)
        return _begin(model, environment.trusted_dataset), sql


@dataclass(frozen=True)
class ConfigDimensionalModel(_ConfigModel):
    """A ``dimensional_model`` pipeline: a movement for each dimension and fact."""

    @classmethod
    def _keys(cls):
        return star.KEYS

    @classmethod
    def _sql(cls, model, environment, path, env_file_path):
        raw = environment.raw_dataset
        loaded = star.DimensionalModel.load(model, path.parent, raw)
        begin = _begin(model, environment.refined_dataset)
        if loaded.sources:
            return begin, StarOverTables(raw, _quote(), loaded)
        name = declaration.text(model["data_vault"], "data_vault")
        found, vault_begin = read_vault(path.parent / name, env_file_path)
        return begin, StarOverVault(raw, _quote(), loaded, found, vault_begin)


def read_vault(path: Path, env_file_path) -> tuple[vault.DataVault, str]:
    """The model of the ``data_vault`` pipeline in ``path``, and how its tables begin."""
    if not path.is_file():
        raise ValueError(f"data_vault: there is no file {path}")
    config, _ = load_yaml(path, env_file_path, ConfigDataVault.yaml_shape)
    try:
        declaration.fields(config, "The pipeline", (), (*_SHARED, *vault.KEYS))
        begin = _begin(config, config["environment"].trusted_dataset)
        return vault.DataVault.load(config, path.parent), begin
    except ValueError as error:
        raise ValueError(f"data_vault: {path}: {error}") from None
