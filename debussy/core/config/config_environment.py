import os
from dataclasses import dataclass

from yaml_env_var_parser import load as yaml_load

#: Keys of Debussy 1.x and the 2.0 pre-releases -> their new names.
RENAMED_KEYS = {"data_lakehouse_connection_id": "warehouse_connection_id"}


@dataclass(frozen=True)
class ConfigEnvironment:
    project: str
    region: str
    zone: str
    artifact_bucket: str
    reverse_etl_bucket: str
    raw_vault_bucket: str
    staging_bucket: str
    raw_vault_dataset: str
    raw_dataset: str
    trusted_dataset: str
    reverse_etl_dataset: str
    temp_dataset: str
    #: The connection of the warehouse and, on Google Cloud, of Cloud Storage
    #: and Dataproc (an Airflow connection, or ``DEBUSSY__GCP__<ID>`` locally).
    warehouse_connection_id: str
    landing_bucket: str | None = None
    #: The warehouse the ``warehouse.*`` actions run on, such as ``bigquery``
    #: (the default) or ``duckdb`` (``debussy.provider.warehouses``).
    warehouse: str | None = None

    def __post_init__(self):
        # create env vars from the env config class with the debussy prefix
        # this is to make possible to use those var on compositions and movements
        prefix = "DEBUSSY"
        for key, value in self.__dict__.items():
            # dont create the env var if there is no value
            if value is None:
                continue

            env_key = f"{prefix}__{key}".upper()
            os.environ[env_key] = value

    @classmethod
    def load_from_file(cls, file_path):
        with open(file_path) as file:
            env_config = yaml_load(file)
        return cls.load_from_dict(env_config, source=file_path)

    @classmethod
    def load_from_dict(cls, env_config: dict, source: str = "the environment"):
        renamed = {key: new for key, new in RENAMED_KEYS.items() if key in env_config}
        if renamed:
            changes = ", ".join(f"{key} is now {new}" for key, new in renamed.items())
            raise ValueError(f"{source}: rename the keys ({changes})")
        return cls(**env_config)
