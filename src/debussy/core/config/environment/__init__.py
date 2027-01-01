"""The environment: the data platform.

Where each layer of data lives, on which warehouse, and with which cloud's credentials.

Debussy is opinionated about the layers a data platform has. It follows the
TRACER model: four inbound layers (Transient, Raw, Clean, Enhanced) and one
outbound layer (Reverse ETL). The environment names every layer, also the
ones that no shipped pipeline writes yet, so that template pipelines and your
own pipelines share the same places::

    name: production               # tells this environment from the others
    platform:                      # the cloud the platform runs on: gcp, aws or azure
      type: gcp
      connection_id: google_cloud_debussy
      project: my-project
      region: us-central1
      zone: us-central1-a
    providers:                     # optional: other clouds, by a name you choose
      partner_aws: {type: aws, connection_id: aws_partner, region: us-east-1}
    warehouse:
      type: bigquery               # or actian (with its own connection_id), duckdb
    layers:
      transient:
        landing_bucket: my-bucket/landing
      raw:
        raw_vault_bucket: my-bucket/raw_vault
        raw_dataset: debussy_raw
      clean:
        trusted_dataset: debussy_trusted
      enhanced:
        refined_dataset: debussy_refined
      reverse_etl:
        reverse_etl_dataset: debussy_reverse_etl
        temp_dataset: debussy_temp
        reverse_etl_bucket: my-bucket/reverse_etl
    engines:                       # engines that run outside the task: Spark
      spark:
        staging_bucket: my-bucket/staging
        artifact_bucket: my-bucket/artifacts

``name`` is required: runs, and what they leave behind, show it, so the development
platform is never taken for the production one. Pipelines read it as
``DEBUSSY__ENVIRONMENT``.

``platform`` is the cloud of the analytic data platform: every bucket of the
file lives on it, the warehouse is hosted on it or reads from it, and the
engines run there. Bucket values name a bucket (an Azure container) and a
path, with no scheme: the platform's provider package turns them into URIs
(``gs://``, ``s3://``, ``abfss://``). Without ``platform`` the environment has
no cloud: buckets are local folders (or map under the storage root) and the
warehouse is DuckDB. ``providers`` are the other clouds of a multi-cloud
company, the transactional side: they give connections to sources and
reverse ETL destinations, never the platform's buckets.

Every key name is unique across the file, so code reads each one flat
(``environment.raw_dataset``), and loading the environment exports each one
as ``DEBUSSY__<KEY>`` (``DEBUSSY__RAW_DATASET``, ``DEBUSSY__PROJECT``...) for
compositions and dbt profiles.
"""

import os
from dataclasses import dataclass, field, fields
from importlib import import_module

from yaml_env_var_parser import load as yaml_load

from debussy.core.config.environment.declarations import (
    bucket_uri_builders,
    engine_declarations,
    engine_default_runners,
    engine_runners,
    storage_schemes,
    warehouse_load_schemes,
)
from debussy.core.config.environment.layers import (  # noqa: F401 (re-exported)
    BUCKET_KEYS,
    LAYER_NAMES,
    LAYER_TYPES,
    CleanLayer,
    EnhancedLayer,
    Layers,
    RawLayer,
    ReverseEtlLayer,
    TransientLayer,
)
from debussy.core.config.environment.migration import (
    FLAT_KEYS,
    flat_to_layered_yaml,
    is_providers_layout,
    providers_to_platform_yaml,
)
from debussy.core.config.environment.parsing import (
    EnvironmentConfigError,
    build_section,
    check_keys,
    check_name,
)
from debussy.core.config.environment.settings import EngineSettings
from debussy.core.local import has_drive, in_local_home

#: The variable with the environment's ``name``.
NAME_VARIABLE = "DEBUSSY__ENVIRONMENT"
#: The provider type that stands for no platform: its ``STORAGE_SCHEMES``
#: entry is the scheme of a bucket when the environment has no platform.
NO_PROVIDER = "none"
#: The catalog of table names when nothing gives one. DuckDB ignores it.
NO_CATALOG = "local"


@dataclass(frozen=True)
class Provider:
    """A cloud: the ``platform``, or one of the other ``providers``.

    ``type`` is one a provider package declares (``gcp``, ``aws``, ``azure``). Keys a cloud needs beyond these, such as Azure's storage ``account``, go in ``options``.
    """

    type: str
    connection_id: str | None = None
    project: str | None = None
    region: str | None = None
    zone: str | None = None
    options: dict = field(default_factory=dict)


@dataclass(frozen=True)
class Warehouse:
    """The warehouse the ``warehouse.*`` actions run on, and its credentials.

    See ``debussy.routing.warehouse``. A warehouse of the platform's cloud
    (BigQuery) uses the platform's credentials; a warehouse that is a service of its own
    (Actian) gives its ``connection_id``. ``catalog`` is the first level of table names
    (``<catalog>.<schema>.<table>``): a Snowflake database, a Databricks catalog. Left
    out, it is the platform's project (BigQuery).
    """

    type: str
    connection_id: str | None = None
    catalog: str | None = None


@dataclass(frozen=True)
class Engine:
    """An engine that runs outside the orchestrator's process, such as Spark.

    It is an ``engines.<name>`` section; the engine packages declare which names exist
    and which keys each needs (see ``engine_declarations``). Engines that run in the
    task's process, such as pandas, need no section: a pipeline picks them, and
    process-wide settings would leak into every other task.

    ``runner`` is where the jobs run, one of the runners the providers declare
    for the engine; left out, the platform's default. The platform gives the
    credentials, project and region. ``staging_bucket`` holds the jobs'
    temporary files and ``artifact_bucket`` the job files, which a runner
    with ``packaged_files`` does not need. ``options`` are the runner's own
    settings, shared by every pipeline.
    """

    runner: str | None = None
    staging_bucket: str | None = None
    artifact_bucket: str | None = None
    options: dict = field(default_factory=dict)


SECTIONS = ("name", "platform", "providers", "warehouse", "layers", "engines")


@dataclass(frozen=True)
class ConfigEnvironment:
    name: str
    layers: Layers
    platform: Provider | None = None
    providers: dict[str, Provider] = field(default_factory=dict)
    warehouse: Warehouse | None = None
    engines: dict[str, Engine] = field(default_factory=dict)

    def __post_init__(self):
        check_name(self.name, "The environment")
        if isinstance(self.warehouse, str):
            object.__setattr__(self, "warehouse", Warehouse(type=self.warehouse))
        schemes = storage_schemes()
        if self.platform is not None and (
            self.platform.type not in schemes or self.platform.type == NO_PROVIDER
        ):
            platforms = sorted(set(schemes) - {NO_PROVIDER})
            raise EnvironmentConfigError(
                f"platform.type: {self.platform.type!r} is not a platform; the "
                f"platforms are {', '.join(platforms)} (leave platform out for "
                "no cloud)"
            )
        for key, value in self._bucket_values():
            if "://" in value:
                _, _, rest = value.partition("://")
                raise EnvironmentConfigError(
                    f"{key}: write the bucket without a scheme ({rest}): the "
                    "platform's cloud gives it"
                )
        self._check_warehouse_reads_platform()
        # Export the values as DEBUSSY__<KEY>, for compositions, movements and
        # dbt profiles.
        for key, value in self.variables().items():
            os.environ[f"DEBUSSY__{key}".upper()] = value

    def _bucket_values(self):
        for name in LAYER_NAMES:
            layer = getattr(self.layers, name)
            for key in BUCKET_KEYS:
                value = getattr(layer, key, None)
                if value:
                    yield f"layers.{name}.{key}", value
        for name, engine in self.engines.items():
            for key in ("staging_bucket", "artifact_bucket"):
                value = getattr(engine, key)
                if value:
                    yield f"engines.{name}.{key}", value

    def _check_warehouse_reads_platform(self) -> None:
        if self.warehouse is None:
            return
        schemes = warehouse_load_schemes().get(self.warehouse.type)
        if schemes is not None and self.platform is None:
            raise EnvironmentConfigError(
                f"The {self.warehouse.type} warehouse needs a platform: the "
                "cloud of its buckets"
            )
        if self.platform is None:
            return
        scheme = storage_schemes()[self.platform.type]
        if schemes is not None and scheme not in schemes:
            raise EnvironmentConfigError(
                f"The {self.warehouse.type} warehouse cannot read {scheme}:// "
                f"buckets ({', '.join(s + '://' for s in schemes)} only): use a "
                "platform it reads from, or another warehouse"
            )

    def variables(self) -> dict[str, str]:
        """The values exported as ``DEBUSSY__<KEY>`` variables."""
        values = {"environment": self.name}
        for name in LAYER_NAMES:
            layer = getattr(self.layers, name)
            values.update({f.name: getattr(layer, f.name) for f in fields(layer)})
        for engine in self.engines.values():
            for key in ("staging_bucket", "artifact_bucket"):
                if getattr(engine, key) is not None:
                    values.setdefault(key, getattr(engine, key))
        # Buckets go out as URIs, so a pipeline can write
        # ``${DEBUSSY__ARTIFACT_BUCKET}/path`` whatever form the file uses.
        for key in BUCKET_KEYS:
            if (bucket := values.get(key)) is not None:
                values[key] = self.storage_uri(bucket)
        if self.warehouse is not None:
            values["warehouse"] = self.warehouse.type
        values["catalog"] = self.catalog
        values["warehouse_connection_id"] = self.warehouse_connection_id
        platform = self.platform
        if platform is not None:
            values["platform"] = platform.type
            for key in ("project", "region", "zone"):
                values[key] = getattr(platform, key)
            values["storage_connection_id"] = platform.connection_id
        return {key: value for key, value in values.items() if value is not None}

    # -- clouds ----------------------------------------------------------
    @property
    def warehouse_provider(self) -> Provider | None:
        """The cloud whose credentials the warehouse uses.

        It is the platform, unless the warehouse has its own connection.
        """
        if self.warehouse is not None and self.warehouse.connection_id:
            return None
        return self.platform

    @property
    def storage_provider(self) -> Provider | None:
        """The cloud of the environment's buckets: the platform."""
        return self.platform

    @property
    def warehouse_connection_id(self) -> str | None:
        """The warehouse's connection, else the platform's.

        It is an Airflow connection, or ``DEBUSSY__GCP__<ID>`` locally.
        """
        if self.warehouse is not None and self.warehouse.connection_id:
            return self.warehouse.connection_id
        return self.platform.connection_id if self.platform else None

    @property
    def project(self) -> str | None:
        """The platform's project (``DEBUSSY__PROJECT``)."""
        return self.platform.project if self.platform else None

    @property
    def catalog(self) -> str:
        """The first level of table names (``<catalog>.<schema>.<table>``).

        It is the warehouse's ``catalog``, else the platform's project, else a
        placeholder that DuckDB ignores.
        """
        if self.warehouse is not None and self.warehouse.catalog:
            return self.warehouse.catalog
        return self.project or NO_CATALOG

    # -- storage ---------------------------------------------------------
    def storage_uri(self, value: str) -> str:
        """The URI of a bucket value, ``<bucket>/<path>``, on the platform.

        Examples: ``gs://bucket/path``, ``s3://bucket/path``,
        ``abfss://container@account.dfs.core.windows.net/path``. A local path
        (``/data``, ``./data``, ``~/data``, ``C:/data``) and a URI are used as they are, except that
        ``.debussy/local`` is the local home (``debussy.core.local``).
        """
        value = in_local_home(value.rstrip("/"))
        if has_drive(value):
            return value.replace("\\", "/")
        if "://" in value or value.startswith(("/", ".", "~")):
            return value
        kind = self.platform.type if self.platform else NO_PROVIDER
        builder = bucket_uri_builders().get(kind)
        if builder is not None:
            module, _, function = builder.partition(":")
            return getattr(import_module(module), function)(value, self.platform)
        return f"{storage_schemes()[kind]}://{value}"

    def provider_for_uri(self, uri: str) -> Provider | None:
        """The cloud of a storage URI, found by its scheme.

        It is the platform, else one of the other providers; ``None`` for a local path.
        """
        scheme, separator, _ = uri.partition("://")
        if not separator:
            return None
        schemes = storage_schemes()
        if self.platform is not None and schemes[self.platform.type] == scheme:
            return self.platform
        matches = [
            provider
            for provider in self.providers.values()
            if schemes.get(provider.type) == scheme
        ]
        if len(matches) > 1:
            raise EnvironmentConfigError(
                f"Several providers serve {scheme}:// URIs; using two of the "
                "same type is not supported yet"
            )
        return matches[0] if matches else None

    def storage_connection_id(self, uri: str) -> str | None:
        """The connection of the cloud that serves ``uri``.

        Else it is the warehouse's connection.
        """
        provider = self.provider_for_uri(self.storage_uri(uri))
        if provider is not None:
            return provider.connection_id
        return self.warehouse_connection_id

    # -- flat names of the layers ----------------------------------------
    @property
    def landing_bucket(self) -> str | None:
        bucket = self.layers.transient.landing_bucket
        return self.storage_uri(bucket) if bucket else None

    @property
    def raw_vault_bucket(self) -> str:
        return self.storage_uri(self.layers.raw.raw_vault_bucket)

    @property
    def raw_dataset(self) -> str:
        return self.layers.raw.raw_dataset

    @property
    def trusted_dataset(self) -> str:
        return self.layers.clean.trusted_dataset

    @property
    def refined_dataset(self) -> str | None:
        return self.layers.enhanced.refined_dataset

    @property
    def reverse_etl_dataset(self) -> str:
        return self.layers.reverse_etl.reverse_etl_dataset

    @property
    def temp_dataset(self) -> str:
        return self.layers.reverse_etl.temp_dataset

    @property
    def reverse_etl_bucket(self) -> str:
        return self.storage_uri(self.layers.reverse_etl.reverse_etl_bucket)

    # -- engines ---------------------------------------------------------
    def engine(self, name: str) -> "EngineSettings":
        """The settings of the engine ``name``.

        They are its runner, and the platform's project, region, zone and connection.
        Fails when the environment has no such engine, or its runner needs what the
        environment does not give.
        """
        engine = self.engines.get(name)
        if engine is None:
            required = engine_declarations().get(name, {}).get("required", ())
            raise EnvironmentConfigError(
                f"This pipeline uses the {name} engine; the environment needs "
                f"engines.{name}" + (f" ({', '.join(required)})" if required else "")
            )
        provider = self.platform
        provider_type = provider.type if provider else NO_PROVIDER
        runners = engine_runners(name)
        runner = engine.runner
        if runners:
            runner = runner or engine_default_runners(name).get(provider_type)
            if runner not in runners:
                raise EnvironmentConfigError(
                    f"engines.{name}.runner: {runner!r} is not a runner of the "
                    f"{name} engine; the runners are {', '.join(sorted(runners))}"
                )
            platform = runners[runner].get("platform")
            if platform and provider_type != platform:
                raise EnvironmentConfigError(
                    f"The {runner} runner runs on a {platform} platform; this "
                    f"environment's platform is {provider_type}"
                )
            if platform and not (provider and provider.project and provider.region):
                raise EnvironmentConfigError(
                    f"The {runner} runner needs the platform's project and region"
                )
            if engine.artifact_bucket is None and not runners[runner].get(
                "packaged_files"
            ):
                raise EnvironmentConfigError(
                    f"The {runner} runner needs engines.{name}.artifact_bucket, "
                    "where debussy env create uploads the job files"
                )
        return EngineSettings(
            runner=runner,
            project=provider.project if provider else None,
            region=provider.region if provider else None,
            zone=provider.zone if provider else None,
            connection_id=provider.connection_id if provider else None,
            staging_bucket=(
                self.storage_uri(engine.staging_bucket)
                if engine.staging_bucket is not None
                else None
            ),
            artifact_bucket=(
                self.storage_uri(engine.artifact_bucket)
                if engine.artifact_bucket is not None
                else None
            ),
            options=dict(engine.options),
        )

    # -- loading ---------------------------------------------------------
    @classmethod
    def load_from_file(cls, file_path):
        with open(file_path, encoding="utf-8") as file:
            env_config = yaml_load(file)
        return cls.load_from_dict(env_config, source=file_path)

    @classmethod
    def load_from_dict(cls, env_config: dict, source: str = "the environment"):
        env_config = dict(env_config or {})
        if "layers" not in env_config and FLAT_KEYS & env_config.keys():
            raise EnvironmentConfigError(
                f"{source} uses the flat layout of earlier versions. The same "
                "values in the new layout:\n\n" + flat_to_layered_yaml(env_config)
            )
        if is_providers_layout(env_config):
            raise EnvironmentConfigError(
                f"{source} uses the layout of the 2.0 pre-releases (the "
                "platform's cloud in providers, buckets with a scheme). The "
                "same values in the new layout:\n\n"
                + providers_to_platform_yaml(env_config)
            )
        check_keys(env_config, SECTIONS, source)
        check_name(env_config.get("name"), source)
        if "layers" not in env_config:
            raise EnvironmentConfigError(f"{source}: layers is required")
        platform = None
        if env_config.get("platform") is not None:
            platform = _provider(env_config["platform"], f"{source}: platform")
        providers = {
            name: _provider(values, f"{source}: providers.{name}")
            for name, values in (env_config.get("providers") or {}).items()
        }
        warehouse = env_config.get("warehouse")
        if isinstance(warehouse, dict):
            warehouse = build_section(Warehouse, warehouse, f"{source}: warehouse")
        layers_config = env_config["layers"] or {}
        check_keys(layers_config, LAYER_NAMES, f"{source}: layers")
        layers = {
            name: build_section(
                LAYER_TYPES[name], layers_config[name], f"{source}: layers.{name}"
            )
            for name in LAYER_NAMES
            if layers_config.get(name) is not None
        }
        for name in ("raw", "clean", "reverse_etl"):
            if name not in layers:
                raise EnvironmentConfigError(f"{source}: layers.{name} is required")
        engines_config = env_config.get("engines") or {}
        declarations = engine_declarations()
        check_keys(engines_config, declarations, f"{source}: engines")
        engines = {}
        for name, values in engines_config.items():
            if not values:
                continue
            where = f"{source}: engines.{name}"
            engines[name] = build_section(Engine, values, where)
            missing = [
                key
                for key in declarations[name].get("required", ())
                if values.get(key) is None
            ]
            if missing:
                raise EnvironmentConfigError(f"{where}: missing {', '.join(missing)}")
        return cls(
            name=env_config["name"],
            layers=Layers(**layers),
            platform=platform,
            providers=providers,
            warehouse=warehouse,
            engines=engines,
        )


def _provider(values, where: str) -> Provider:
    if not isinstance(values, dict):
        raise EnvironmentConfigError(f"{where} must be a mapping")
    values = dict(values)
    if "type" not in values:
        raise EnvironmentConfigError(f"{where} needs a type")
    known = {f.name for f in fields(Provider)} - {"options"}
    options = {k: values.pop(k) for k in list(values) if k not in known}
    return Provider(**values, options=options)
