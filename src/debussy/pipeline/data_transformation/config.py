from debussy.core.config.composition import ConfigComposition
from debussy.core.config.shape import YamlShape, load_yaml
from debussy.pipeline.data_transformation.movement_parameters import (
    DbtMovementParameters,
    DbtParameters,
)


class ConfigTransformComposition(ConfigComposition):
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
