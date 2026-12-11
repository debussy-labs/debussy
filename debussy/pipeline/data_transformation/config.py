from yaml_env_var_parser import load as yaml_load

from debussy.core.config.composition import ConfigComposition
from debussy.core.config.environment import ConfigEnvironment
from debussy.core.config.loading import drop_loader_keys
from debussy.core.config.pipeline import pipeline_from_config
from debussy.pipeline.data_transformation.movement_parameters import (
    DbtMovementParameters,
    DbtParameters,
)


class ConfigTransformComposition(ConfigComposition):
    @classmethod
    def load_from_file(cls, composition_config_file_path, env_file_path):

        env_config = ConfigEnvironment.load_from_file(env_file_path)

        with open(composition_config_file_path) as file:
            config = yaml_load(file)
        drop_loader_keys(config)
        config["environment"] = env_config
        movements_parameters = []
        for movement_parameters_dict in config["transformation_parameters"]:
            dbt_run_parameters = movement_parameters_dict["dbt_run_parameters"]
            dbt_run_param = DbtParameters(**dbt_run_parameters)
            name = movement_parameters_dict["name"]
            movement_parameter = DbtMovementParameters(
                name=name, dbt_run_parameters=dbt_run_param
            )
            movements_parameters.append(movement_parameter)
        del config["transformation_parameters"]
        config["movements_parameters"] = movements_parameters
        config["pipeline"] = pipeline_from_config(
            config, str(composition_config_file_path)
        )
        return cls(**config)
