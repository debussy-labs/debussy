from dataclasses import dataclass

from yaml_env_var_parser import load as yaml_load

from debussy.core.config.config_dag_parameters import ConfigDagParameters
from debussy.core.config.config_environment import ConfigEnvironment
from debussy.core.config.loader_keys import drop_loader_keys
from debussy.pipeline.data_ingestion.config.base import ConfigDataIngestionBase
from debussy.pipeline.data_ingestion.config.movement_parameters.rdbms_data_ingestion import (
    RdbmsDataIngestionMovementParameters,
)

#: Extraction engines: pandas reads the query in the task's own process,
#: dataproc runs a PySpark job on a Dataproc cluster or serverless batch. Each
#: has a motif builder in RdbmsIngestionComposition.extraction_motif_builders.
EXTRACTION_ENGINES = ("pandas", "dataproc")


@dataclass(frozen=True)
class ConfigRdbmsDataIngestion(ConfigDataIngestionBase):
    #: Where the source connection is: a Secret Manager secret
    #: (``projects/<project>/secrets/<name>``), ``env:<VARIABLE>`` or
    #: ``file:<path>``. See ``debussy.pipeline.data_ingestion.rdbms_extract``.
    secret_manager_uri: str
    dataproc_config: dict | None = None
    #: ``pandas`` or ``dataproc``. Defaults to ``dataproc`` when a
    #: ``dataproc_config`` is given, else ``pandas``.
    extraction_engine: str | None = None

    def __post_init__(self):
        engine = self.extraction_engine or (
            "dataproc" if self.dataproc_config is not None else "pandas"
        )
        if engine not in EXTRACTION_ENGINES:
            raise ValueError(
                f"Invalid extraction_engine {engine!r}; "
                f"expected one of {list(EXTRACTION_ENGINES)}"
            )
        object.__setattr__(self, "extraction_engine", engine)
        if engine == "dataproc" and self.dataproc_config is None:
            raise ValueError(
                "extraction_engine dataproc needs dataproc_config "
                "(or dataproc_serverless_config)"
            )
        # Fill in the default PySpark script here and not in load_from_file, so a
        # config built in Python is complete too.
        if (
            self.dataproc_config is not None
            and self.dataproc_config.get("pyspark_script") is None
        ):
            dataproc_config = {
                **self.dataproc_config,
                "pyspark_script": (
                    f"gs://{self.environment.artifact_bucket}"
                    "/pyspark-scripts/jdbc-to-gcs/jdbc_to_gcs_hash_key.py"
                ),
            }
            object.__setattr__(self, "dataproc_config", dataproc_config)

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
