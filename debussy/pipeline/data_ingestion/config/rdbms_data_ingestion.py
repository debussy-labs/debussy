from dataclasses import dataclass

from yaml_env_var_parser import load as yaml_load

from debussy.core.config.dag_parameters import ConfigDagParameters
from debussy.core.config.environment.environment import ConfigEnvironment
from debussy.core.config.loading import drop_loader_keys
from debussy.pipeline.data_ingestion.config.base import ConfigDataIngestionBase
from debussy.pipeline.data_ingestion.config.movement_parameters.rdbms_data_ingestion import (
    RdbmsDataIngestionMovementParameters,
)

#: Extraction engines: pandas reads the query in the task's own process,
#: spark runs a PySpark job on the environment's Spark runner
#: (``engines.spark.runner``). Each has a motif builder in
#: RdbmsIngestionComposition.extraction_motif_builders.
EXTRACTION_ENGINES = ("pandas", "spark")
#: Old names of extraction engines.
ENGINE_ALIASES = {"dataproc": "spark"}
#: The keys of ``spark_config``.
SPARK_CONFIG_KEYS = (
    "runner",
    "options",
    "packages",
    "jar_file_uris",
    "properties",
    "main_file_uri",
)


@dataclass(frozen=True)
class ConfigRdbmsDataIngestion(ConfigDataIngestionBase):
    #: The source database's connection: an Airflow connection id (locally
    #: ``DEBUSSY__CONNECTION__<ID>``), ``env:<VARIABLE>``, ``file:<path>`` or
    #: a Secret Manager secret (``projects/<project>/secrets/<name>``). See
    #: ``debussy.provider.connections``.
    source_connection: str | None = None
    #: The old name of ``source_connection``.
    secret_manager_uri: str | None = None
    #: ``pandas`` or ``spark`` (old name: ``dataproc``). Defaults to
    #: ``spark`` when a ``spark_config`` or ``dataproc_config`` is given,
    #: else ``pandas``.
    extraction_engine: str | None = None
    #: The Spark job's settings, all optional: ``runner`` (pins the pipeline
    #: to a runner, over ``engines.spark.runner``), ``options`` (the runner's own,
    #: merged over ``engines.spark.options``), ``packages`` (Maven
    #: coordinates, such as the JDBC driver), ``jar_file_uris``,
    #: ``properties`` and ``main_file_uri`` (a job file of your own instead of
    #: ``debussy.engine.spark.rdbms_to_storage``).
    spark_config: dict | None = None
    #: The old Spark settings: the Dataproc runner's options, plus ``type``
    #: (``managed`` or ``serverless``: the runner when the environment names
    #: none) and ``pyspark_script`` (``main_file_uri``).
    dataproc_config: dict | None = None

    def __post_init__(self):
        connection = self.source_connection or self.secret_manager_uri
        if (
            self.source_connection
            and self.secret_manager_uri
            and self.source_connection != self.secret_manager_uri
        ):
            raise ValueError(
                "Set source_connection only: secret_manager_uri is its old name"
            )
        if not connection:
            raise ValueError("source_connection is required")
        object.__setattr__(self, "source_connection", connection)
        object.__setattr__(self, "secret_manager_uri", connection)

        if self.spark_config is not None and self.dataproc_config is not None:
            raise ValueError("Set spark_config only: dataproc_config is its old form")
        engine = self.extraction_engine or (
            "spark"
            if self.spark_config is not None or self.dataproc_config is not None
            else "pandas"
        )
        engine = ENGINE_ALIASES.get(engine, engine)
        if engine not in EXTRACTION_ENGINES:
            raise ValueError(
                f"Invalid extraction_engine {engine!r}; "
                f"expected one of {list(EXTRACTION_ENGINES)}"
            )
        object.__setattr__(self, "extraction_engine", engine)
        if self.spark_config is not None:
            unknown = sorted(set(self.spark_config) - set(SPARK_CONFIG_KEYS))
            if unknown:
                raise ValueError(
                    f"spark_config: unknown keys {', '.join(unknown)} "
                    f"(valid keys: {', '.join(SPARK_CONFIG_KEYS)})"
                )

    @property
    def spark_settings(self) -> dict:
        """``spark_config``, or the same settings read from the old
        ``dataproc_config``."""
        if self.spark_config is not None:
            return dict(self.spark_config)
        if self.dataproc_config is None:
            return {}
        options = dict(self.dataproc_config)
        options.pop("type", None)
        settings = {"options": options}
        if options.get("pyspark_script"):
            settings["main_file_uri"] = options.pop("pyspark_script")
        options.pop("pyspark_script", None)
        return settings

    def spark_runner(self) -> str:
        """The Spark runner: ``spark_config``'s ``runner``, else the
        environment's ``engines.spark.runner``, else the old
        ``dataproc_config``'s ``type``, else the provider's default."""
        if self.spark_config and self.spark_config.get("runner"):
            return self.spark_config["runner"]
        engine = self.environment.engines.get("spark")
        if engine is not None and engine.runner:
            return engine.runner
        if self.dataproc_config is not None:
            serverless = self.dataproc_config.get("type") == "serverless"
            return "dataproc_serverless" if serverless else "dataproc"
        return self.environment.engine("spark").runner

    @classmethod
    def load_from_file(cls, composition_config_file_path, env_file_path):

        env_config = ConfigEnvironment.load_from_file(env_file_path)

        with open(composition_config_file_path) as file:
            config = yaml_load(file)
        drop_loader_keys(config)
        config["environment"] = env_config

        extract_movements = [
            RdbmsDataIngestionMovementParameters.load_from_dict(parameters)
            for parameters in config["ingestion_parameters"]
        ]
        del config["ingestion_parameters"]
        config["movements_parameters"] = extract_movements
        config["dag_parameters"] = ConfigDagParameters.create_from_dict(
            config["dag_parameters"]
        )

        # config dataproc (serverless or managed)
        if all(
            key in config for key in ("dataproc_config", "dataproc_serverless_config")
        ):
            raise ValueError(
                "Use either dataproc_config or dataproc_serverless_config, not both!"
            )

        if config.get("dataproc_serverless_config") is not None:
            config["dataproc_config"] = config.pop("dataproc_serverless_config")
            config["dataproc_config"]["type"] = "serverless"

        return cls(**config)
