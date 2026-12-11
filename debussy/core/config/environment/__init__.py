"""The environment: where each layer of data lives, on which warehouse, and
with which provider's credentials.

Debussy is opinionated about the layers a data platform has. It follows the
TRACER model: four inbound layers (Transient, Raw, Clean, Enhanced) and one
outbound layer (Reverse ETL). The environment names every layer, also the
ones that no shipped pipeline writes yet, so that template pipelines and your
own pipelines share the same places::

    providers:                     # by a name you choose; type: a provider's (gcp, none...)
      main:
        type: gcp
        connection_id: google_cloud_debussy
        project: my-project
        region: us-central1
        zone: us-central1-a
    warehouse:
      type: bigquery               # or duckdb
      provider: main
    layers:
      transient:
        landing_bucket: gs://my-bucket/landing
      raw:
        raw_vault_bucket: gs://my-bucket/raw_vault
        raw_dataset: debussy_raw
      clean:
        trusted_dataset: debussy_trusted
      enhanced:
        refined_dataset: debussy_refined
      reverse_etl:
        reverse_etl_dataset: debussy_reverse_etl
        temp_dataset: debussy_temp
        reverse_etl_bucket: gs://my-bucket/reverse_etl
    engines:                       # engines that run outside the task: Spark
      spark:
        provider: main
        staging_bucket: gs://my-bucket/staging
        artifact_bucket: gs://my-bucket/artifacts

Every key name is unique across the file, so code reads each one flat
(``environment.raw_dataset``), and loading the environment exports each one
as ``DEBUSSY__<KEY>`` (``DEBUSSY__RAW_DATASET``, ``DEBUSSY__PROJECT``...) for
compositions and dbt profiles.
"""

import os
from dataclasses import MISSING, dataclass, field, fields

from yaml_env_var_parser import load as yaml_load

from debussy.core.config.environment.migration import (
    FLAT_KEYS,
    flat_to_layered_yaml,
)

#: The provider type that stands for no provider: its ``STORAGE_SCHEMES``
#: entry is the scheme of a bucket without one when no provider has storage.
NO_PROVIDER = "none"
#: The catalog of table names when nothing gives one. DuckDB ignores it.
NO_CATALOG = "local"


def storage_schemes() -> dict[str, str]:
    """Provider type -> the scheme of its storage URIs, as the providers
    declare them (``STORAGE_SCHEMES`` in each provider package)."""
    from debussy.provider import declared

    return declared("STORAGE_SCHEMES")


def engine_declarations() -> dict[str, dict]:
    """Engine name -> what its ``engines.<name>`` section needs, as the engine
    packages declare it (``ENVIRONMENT`` in ``debussy.engine.<package>``):

    * ``required``: the keys the section must have.
    * ``runners``: the name of the provider declaration that lists the
      engine's runners (runner -> its declaration), when the engine runs on a
      runner. ``default_runners`` names the one that gives each provider type
      its default runner.
    * ``flat_keys``: the keys of the flat layout of earlier versions that
      belong to the engine (``debussy.core.config.environment.migration``).
    """
    from debussy.engine import declared

    return declared("ENVIRONMENT")


def engine_runners(name: str) -> dict[str, dict]:
    """The runners of the engine ``name`` -> their declarations, as the
    providers declare them; empty for an engine without runners."""
    from debussy.provider import declared

    declaration = engine_declarations().get(name, {})
    return declared(declaration["runners"]) if "runners" in declaration else {}


def engine_default_runners(name: str) -> dict[str, str]:
    """Provider type -> the default runner of the engine ``name``."""
    from debussy.provider import declared

    declaration = engine_declarations().get(name, {})
    if "default_runners" not in declaration:
        return {}
    return declared(declaration["default_runners"])


class EnvironmentConfigError(ValueError):
    """An environment that cannot be loaded."""


@dataclass(frozen=True)
class Provider:
    """A provider the pipelines use: a cloud such as ``gcp``, or a service
    such as a cloud-agnostic warehouse. ``type`` is one its provider package
    declares (``debussy.provider``). Keys a provider needs beyond these go in
    ``options``."""

    type: str
    connection_id: str | None = None
    project: str | None = None
    region: str | None = None
    zone: str | None = None
    options: dict = field(default_factory=dict)


@dataclass(frozen=True)
class Warehouse:
    """The warehouse the ``warehouse.*`` actions run on
    (``debussy.provider.routing.warehouse``), and the provider whose credentials it
    uses. ``provider`` may be left out when there is one provider.
    ``catalog`` is the first level of table names
    (``<catalog>.<schema>.<table>``): a Snowflake database, a Databricks
    catalog. Left out, it is the provider's project (BigQuery)."""

    type: str
    provider: str | None = None
    catalog: str | None = None


@dataclass(frozen=True)
class TransientLayer:
    """Data as it arrives. Reserved for template pipelines that land files."""

    landing_bucket: str | None = None


@dataclass(frozen=True)
class RawLayer:
    """Data in a uniform format with its load metadata: the raw vault in
    storage (full history) and the raw tables in the warehouse."""

    raw_vault_bucket: str
    raw_dataset: str


@dataclass(frozen=True)
class CleanLayer:
    """Validated, deduplicated data."""

    trusted_dataset: str


@dataclass(frozen=True)
class EnhancedLayer:
    """Enriched data, business rules applied."""

    refined_dataset: str | None = None


@dataclass(frozen=True)
class ReverseEtlLayer:
    """The outbound layer: query results, their snapshots, and the files
    delivered to other systems."""

    reverse_etl_dataset: str
    temp_dataset: str
    reverse_etl_bucket: str


@dataclass(frozen=True)
class Layers:
    raw: RawLayer
    clean: CleanLayer
    reverse_etl: ReverseEtlLayer
    transient: TransientLayer = field(default_factory=TransientLayer)
    enhanced: EnhancedLayer = field(default_factory=EnhancedLayer)


@dataclass(frozen=True)
class Engine:
    """An engine that runs outside the orchestrator's process, such as Spark
    (``engines.<name>``; the engine packages declare which names exist and
    which keys each needs, see ``engine_declarations``). Engines that run in
    the task's process, such as pandas, need no section: a pipeline picks
    them, and process-wide settings would leak into every other task.

    ``runner`` is where the jobs run, one of the runners the providers declare
    for the engine; left out, it is the provider's default. ``provider`` gives
    the credentials, project and region. ``staging_bucket`` holds the jobs'
    temporary files and ``artifact_bucket`` the job files, which a runner
    with ``packaged_files`` does not need. ``options`` are the runner's own
    settings, shared by every pipeline."""

    provider: str | None = None
    runner: str | None = None
    staging_bucket: str | None = None
    artifact_bucket: str | None = None
    options: dict = field(default_factory=dict)


#: The order of the layers, as in TRACER.
LAYER_NAMES = ("transient", "raw", "clean", "enhanced", "reverse_etl")
LAYER_TYPES = {
    "transient": TransientLayer,
    "raw": RawLayer,
    "clean": CleanLayer,
    "enhanced": EnhancedLayer,
    "reverse_etl": ReverseEtlLayer,
}
SECTIONS = ("providers", "warehouse", "layers", "engines")
#: The keys whose value is a bucket (exported as a URI).
BUCKET_KEYS = (
    "landing_bucket",
    "raw_vault_bucket",
    "reverse_etl_bucket",
    "staging_bucket",
    "artifact_bucket",
)


@dataclass(frozen=True)
class ConfigEnvironment:
    layers: Layers
    providers: dict[str, Provider] = field(default_factory=dict)
    warehouse: Warehouse | None = None
    engines: dict[str, Engine] = field(default_factory=dict)

    def __post_init__(self):
        if isinstance(self.warehouse, str):
            object.__setattr__(self, "warehouse", Warehouse(type=self.warehouse))
        for name in (
            self.warehouse and self.warehouse.provider,
            *(engine.provider for engine in self.engines.values()),
        ):
            if name is not None and name not in self.providers:
                raise EnvironmentConfigError(
                    f"No provider named {name!r}: the providers are "
                    f"{', '.join(self.providers) or 'none'}"
                )
        # Export the values as DEBUSSY__<KEY>, for compositions, movements and
        # dbt profiles.
        for key, value in self.variables().items():
            os.environ[f"DEBUSSY__{key}".upper()] = value

    def variables(self) -> dict[str, str]:
        """The values exported as ``DEBUSSY__<KEY>`` variables."""
        values = {}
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
            if values.get(key) is not None:
                values[key] = self.storage_uri(values[key])
        if self.warehouse is not None:
            values["warehouse"] = self.warehouse.type
        values["catalog"] = self.catalog
        provider = self.warehouse_provider
        if provider is not None:
            values["warehouse_connection_id"] = provider.connection_id
            values["project"] = provider.project
            values["region"] = provider.region
            values["zone"] = provider.zone
        return {key: value for key, value in values.items() if value is not None}

    # -- providers -------------------------------------------------------
    def provider(self, name: str | None) -> Provider | None:
        """The provider called ``name``, or the only provider when ``name`` is
        ``None``."""
        if name is not None:
            return self.providers[name]
        if len(self.providers) == 1:
            return next(iter(self.providers.values()))
        return None

    @property
    def warehouse_provider(self) -> Provider | None:
        return self.provider(self.warehouse.provider if self.warehouse else None)

    @property
    def warehouse_connection_id(self) -> str | None:
        """The connection of the warehouse's provider (an Airflow connection,
        or ``DEBUSSY__GCP__<ID>`` locally)."""
        provider = self.warehouse_provider
        return provider.connection_id if provider else None

    @property
    def project(self) -> str | None:
        """The warehouse provider's project (``DEBUSSY__PROJECT``)."""
        provider = self.warehouse_provider
        return provider.project if provider else None

    @property
    def catalog(self) -> str:
        """The first level of table names (``<catalog>.<schema>.<table>``):
        the warehouse's ``catalog``, else its provider's project, else a
        placeholder that DuckDB ignores."""
        if self.warehouse is not None and self.warehouse.catalog:
            return self.warehouse.catalog
        return self.project or NO_CATALOG

    # -- storage ---------------------------------------------------------
    def storage_uri(self, value: str) -> str:
        """The URI of a bucket value. A value with a scheme (``gs://``) is
        used as is, and so is a local path (``/data``, ``./data``,
        ``~/data``). A value without either, such as ``my-bucket/raw_vault``,
        gets the scheme of the provider that has storage."""
        value = value.rstrip("/")
        if "://" in value or value.startswith(("/", ".", "~")):
            return value
        return f"{self._default_scheme()}://{value}"

    def _default_scheme(self) -> str:
        storage = storage_schemes()
        schemes = {
            storage[provider.type]
            for provider in self.providers.values()
            if provider.type in storage
        }
        if not schemes:
            return storage[NO_PROVIDER]
        if len(schemes) > 1:
            raise EnvironmentConfigError(
                "Several providers have storage: write each bucket as a URI "
                f"({', '.join(sorted(s + '://' for s in schemes))})"
            )
        return schemes.pop()

    def provider_for_uri(self, uri: str) -> Provider | None:
        """The provider of a storage URI, found by its scheme; ``None`` for a
        local path."""
        scheme, separator, _ = uri.partition("://")
        if not separator:
            return None
        matches = [
            provider
            for provider in self.providers.values()
            if storage_schemes().get(provider.type) == scheme
        ]
        if len(matches) > 1:
            raise EnvironmentConfigError(
                f"Several providers serve {scheme}:// URIs; using two of the "
                "same type is not supported yet"
            )
        return matches[0] if matches else None

    def storage_connection_id(self, uri: str) -> str | None:
        """The connection of the provider that serves ``uri``, else the
        warehouse's connection."""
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
        """The settings of the engine ``name``: its runner, and its
        provider's project, region, zone and connection. Fails when the
        environment has no such engine, or its runner needs what the section
        does not give."""
        engine = self.engines.get(name)
        if engine is None:
            required = engine_declarations().get(name, {}).get("required", ())
            raise EnvironmentConfigError(
                f"This pipeline uses the {name} engine; the environment needs "
                f"engines.{name}" + (f" ({', '.join(required)})" if required else "")
            )
        provider = self.provider(engine.provider) if self.providers else None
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
            if runners[runner].get("provider") and not (
                provider and provider.project and provider.region
            ):
                raise EnvironmentConfigError(
                    f"The {runner} runner needs engines.{name}.provider (or a "
                    "single provider) with a project and a region"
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
        with open(file_path) as file:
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
        _check_keys(env_config, SECTIONS, source)
        if "layers" not in env_config:
            raise EnvironmentConfigError(f"{source}: layers is required")
        providers = {}
        for name, values in (env_config.get("providers") or {}).items():
            values = dict(values or {})
            if "type" not in values:
                raise EnvironmentConfigError(f"{source}: providers.{name} needs a type")
            known = {f.name for f in fields(Provider)} - {"options"}
            options = {k: values.pop(k) for k in list(values) if k not in known}
            providers[name] = Provider(**values, options=options)
        warehouse = env_config.get("warehouse")
        if isinstance(warehouse, dict):
            warehouse = _build(Warehouse, warehouse, f"{source}: warehouse")
        layers_config = env_config["layers"] or {}
        _check_keys(layers_config, LAYER_NAMES, f"{source}: layers")
        layers = {
            name: _build(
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
        _check_keys(engines_config, declarations, f"{source}: engines")
        engines = {}
        for name, values in engines_config.items():
            if not values:
                continue
            where = f"{source}: engines.{name}"
            engines[name] = _build(Engine, values, where)
            missing = [
                key
                for key in declarations[name].get("required", ())
                if values.get(key) is None
            ]
            if missing:
                raise EnvironmentConfigError(f"{where}: missing {', '.join(missing)}")
        return cls(
            layers=Layers(**layers),
            providers=providers,
            warehouse=warehouse,
            engines=engines,
        )


@dataclass(frozen=True)
class EngineSettings:
    """An engine's section with its provider's values filled in and its
    buckets as URIs (``ConfigEnvironment.engine``)."""

    runner: str | None
    project: str | None
    region: str | None
    zone: str | None
    connection_id: str | None
    staging_bucket: str | None
    artifact_bucket: str | None
    options: dict = field(default_factory=dict)


def _check_keys(values: dict, allowed, where: str) -> None:
    if not isinstance(values, dict):
        raise EnvironmentConfigError(f"{where} must be a mapping")
    unknown = sorted(values.keys() - set(allowed))
    if unknown:
        raise EnvironmentConfigError(
            f"{where}: unknown keys {', '.join(unknown)} "
            f"(valid keys: {', '.join(allowed)})"
        )


def _build(cls, values, where: str):
    values = values or {}
    names = [f.name for f in fields(cls)]
    _check_keys(values, names, where)
    required = [
        f.name
        for f in fields(cls)
        if f.default is MISSING and f.default_factory is MISSING
    ]
    missing = [name for name in required if name not in values]
    if missing:
        raise EnvironmentConfigError(f"{where}: missing {', '.join(missing)}")
    return cls(**values)
