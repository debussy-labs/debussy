"""The configurations of the pipelines whose SQL Debussy writes from a model."""

from dataclasses import dataclass
from pathlib import Path

from debussy.core.config.shape import YamlShape, load_yaml
from debussy.pipeline.data_transformation.config import ConfigSqlTransformation
from debussy.pipeline.data_transformation.modeling import declaration, vault
from debussy.pipeline.data_transformation.modeling.select import VaultSql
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


@dataclass(frozen=True)
class ConfigDataVault(ConfigSqlTransformation):
    """A ``data_vault`` pipeline: a movement for each hub, link, satellite and code."""

    yaml_shape = YamlShape(has_movements=False)

    @classmethod
    def load_from_file(cls, composition_config_file_path, env_file_path):
        config, _ = load_yaml(
            composition_config_file_path, env_file_path, cls.yaml_shape
        )
        environment = config["environment"]
        try:
            declaration.fields(config, "The pipeline", (), (*_SHARED, *vault.KEYS))
            model = {key: config.pop(key, None) for key in vault.KEYS}
            loaded = vault.DataVault.load(
                model, Path(composition_config_file_path).parent
            )
            sql = VaultSql(loaded, environment.raw_dataset, _quote())
            for key in ("prefix", "dataset"):
                if model[key] is not None:
                    declaration.text(model[key], key)
            dataset = model["dataset"] or environment.trusted_dataset
            config["movements_parameters"] = [
                SqlMovementParameters(
                    name=name,
                    query=query,
                    destination_table=f"{dataset}.{model['prefix'] or ''}{name}",
                )
                for name, query in sql.tables().items()
            ]
            return cls(**config)
        except ValueError as error:
            raise ValueError(f"{composition_config_file_path}: {error}") from None
