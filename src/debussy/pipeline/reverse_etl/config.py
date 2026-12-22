from debussy.core.config.composition import ConfigComposition
from debussy.core.config.environment import ConfigEnvironment
from debussy.core.config.pipeline import as_pipeline
from debussy.core.config.shape import YamlShape, load_yaml
from debussy.pipeline.reverse_etl.movement_parameters import (
    ReverseEtlMovementParameters,
)

#: The engines that load the exported files into a database: ``pandas`` runs
#: in the task (``storage.to_rdbms``), ``spark`` on the environment's Spark
#: runner (``engines.spark.runner``), through a staging table.
LOAD_ENGINES = ("pandas", "spark")
#: The keys of ``spark_config``.
SPARK_CONFIG_KEYS = (
    "runner",
    "options",
    "packages",
    "jar_file_uris",
    "properties",
    "main_file_uri",
    "write_partitions",
)


class ConfigReverseEtl(ConfigComposition):
    yaml_shape = YamlShape(
        movements_key="extraction_movements",
        engine_key="load_engine",
        engines_with_settings=("spark",),
        python_movements_key="extraction_movements",
    )

    def __init__(
        self,
        name,
        description,
        pipeline,
        extraction_movements: list[ReverseEtlMovementParameters],
        environment: ConfigEnvironment,
        load_engine: str | None = None,
        spark_config: dict | None = None,
    ):
        super().__init__(
            name=name,
            description=description,
            movements_parameters=extraction_movements,
            environment=environment,
            pipeline=as_pipeline(pipeline),
        )
        engine = load_engine or ("spark" if spark_config is not None else "pandas")
        if engine not in LOAD_ENGINES:
            raise ValueError(
                f"Invalid engine {engine!r}; expected one of {list(LOAD_ENGINES)}"
            )
        if spark_config is not None:
            unknown = sorted(set(spark_config) - set(SPARK_CONFIG_KEYS))
            if unknown:
                raise ValueError(
                    f"engine: unknown spark keys {', '.join(unknown)} "
                    f"(valid keys: {', '.join(SPARK_CONFIG_KEYS)})"
                )
        #: ``pandas`` (the default) or ``spark``; a ``spark_config`` alone
        #: means ``spark``. Only database destinations load.
        object.__setattr__(self, "load_engine", engine)
        #: The Spark job's settings, all optional: ``runner`` (over
        #: ``engines.spark.runner``), ``options`` (merged over
        #: ``engines.spark.options``), ``packages`` (Maven coordinates, such as
        #: the JDBC driver), ``jar_file_uris``, ``properties``,
        #: ``main_file_uri`` (a job of your own instead of
        #: ``debussy.engine.spark.storage_to_rdbms``) and ``write_partitions``
        #: (the parallel JDBC connections).
        object.__setattr__(self, "spark_config", spark_config)

    @property
    def spark_settings(self) -> dict:
        return dict(self.spark_config or {})

    def spark_runner(self) -> str:
        """The Spark runner of the reverse ETL.

        It is ``spark_config``'s ``runner``, else the environment's
        ``engines.spark.runner``, else the provider's default.
        """
        if self.spark_settings.get("runner"):
            return self.spark_settings["runner"]
        return self.environment.engine("spark").runner

    @classmethod
    def load_from_file(cls, composition_config_file_path, env_file_path):
        config, movements = load_yaml(
            composition_config_file_path, env_file_path, cls.yaml_shape
        )
        config["extraction_movements"] = [
            ReverseEtlMovementParameters.load_from_dict(parameters)
            for parameters in movements
        ]
        return cls(**config)
