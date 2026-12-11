from dataclasses import dataclass

from debussy.core.config.shape import YamlShape, load_yaml
from debussy.pipeline.data_ingestion.config.base import ConfigDataIngestionBase
from debussy.pipeline.data_ingestion.config.movement_parameters import (
    BigQueryDataIngestionMovementParameters,
)


@dataclass(frozen=True)
class ConfigBigQueryDataIngestion(ConfigDataIngestionBase):
    yaml_shape = YamlShape(
        movements_key="ingestion_parameters", source_keys=("type", "name")
    )

    @classmethod
    def load_from_file(cls, composition_config_file_path, env_file_path):
        config, movements = load_yaml(
            composition_config_file_path, env_file_path, cls.yaml_shape
        )
        config["movements_parameters"] = [
            BigQueryDataIngestionMovementParameters(**parameters)
            for parameters in movements
        ]
        return cls(**config)
