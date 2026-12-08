"""The environment: where each layer of data lives, on which warehouse, and
with which provider's credentials.

Debussy is opinionated about the layers a data platform has. It follows the
TRACER model: four inbound layers (Transient, Raw, Clean, Enhanced) and one
outbound layer (Reverse ETL). The environment names every layer, also the
ones that no shipped pipeline writes yet, so that template pipelines and your
own pipelines share the same places::

    providers:                     # by a name you choose; type = debussy.provider.<type>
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
    engines:                       # only for pipelines that use the engine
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

import yaml
from yaml_env_var_parser import load as yaml_load

#: The provider type that stands for no provider: its ``STORAGE_SCHEMES``
#: entry is the scheme of a bucket without one when no provider has storage.
NO_PROVIDER = "none"
#: The catalog of table names when nothing gives one. DuckDB ignores it.
NO_CATALOG = "local"


def storage_schemes() -> dict[str, str]:
    """Provider type -> the scheme of its storage URIs, as the providers
    declare them (``STORAGE_SCHEMES`` in ``debussy.provider.<package>``)."""
    from debussy.provider import declared

    return declared("STORAGE_SCHEMES")


def spark_runners() -> dict[str, dict]:
    """Spark runner -> its declaration (``SPARK_RUNNERS`` in the provider
    packages, see ``debussy.provider.spark``)."""
    from debussy.provider import declared

    return declared("SPARK_RUNNERS")


def spark_default_runners() -> dict[str, str]:
    """Provider type -> its default Spark runner (``SPARK_DEFAULT_RUNNERS``)."""
    from debussy.provider import declared

    return declared("SPARK_DEFAULT_RUNNERS")


def _flat_layout() -> tuple[str, str]:
    """The provider type and warehouse of the flat layout of earlier versions
    (``FLAT_LAYOUT``, declared by the provider they ran on)."""
    from debussy.provider import declared

    layout = declared("FLAT_LAYOUT")
    return layout["provider"], layout["warehouse"]


class EnvironmentConfigError(ValueError):
    """An environment that cannot be loaded."""


@dataclass(frozen=True)
class Provider:
    """A provider the pipelines use: a cloud such as ``gcp``, or a service
    such as a cloud-agnostic warehouse. ``type`` names its package,
    ``debussy.provider.<type>``. Keys a provider needs beyond these go in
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
    (``debussy.provider.warehouses``), and the provider whose credentials it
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
class SparkEngine:
    """The Spark engine: where its jobs run (``runner``, one of the runners
    the providers declare, ``debussy.provider.spark``), with which provider's
    credentials, project and region, and the runner's ``options`` shared by
    every pipeline. ``runner`` left out is the provider's default.
    ``staging_bucket`` holds the jobs' temporary files (and the cluster's, on
    runners that start one); ``artifact_bucket`` holds the job files, which a
    runner with ``packaged_files`` (the local one) does not need."""

    staging_bucket: str
    artifact_bucket: str | None = None
    provider: str | None = None
    runner: str | None = None
    options: dict = field(default_factory=dict)


@dataclass(frozen=True)
class Engines:
    spark: SparkEngine | None = None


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
#: Top-level keys of the flat layout of Debussy 1.x and the 2.0 pre-releases.
FLAT_KEYS = frozenset(
    {
        "project",
        "region",
        "zone",
        "artifact_bucket",
        "reverse_etl_bucket",
        "raw_vault_bucket",
        "staging_bucket",
        "landing_bucket",
        "raw_vault_dataset",
        "raw_dataset",
        "trusted_dataset",
        "reverse_etl_dataset",
        "temp_dataset",
        "warehouse_connection_id",
        "data_lakehouse_connection_id",
    }
)


@dataclass(frozen=True)
class ConfigEnvironment:
    layers: Layers
    providers: dict[str, Provider] = field(default_factory=dict)
    warehouse: Warehouse | None = None
    engines: Engines = field(default_factory=Engines)

    def __post_init__(self):
        if isinstance(self.warehouse, str):
            object.__setattr__(self, "warehouse", Warehouse(type=self.warehouse))
        for name in (self.warehouse and self.warehouse.provider,) + (
            (self.engines.spark.provider,) if self.engines.spark else ()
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
        if self.engines.spark is not None:
            values["staging_bucket"] = self.engines.spark.staging_bucket
            values["artifact_bucket"] = self.engines.spark.artifact_bucket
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
    @property
    def spark(self) -> "SparkSettings":
        """The Spark engine's settings: its runner, and its provider's
        project, region, zone and connection. Fails when the environment has
        no Spark engine, or its runner needs a provider it does not have."""
        spark = self.engines.spark
        if spark is None:
            raise EnvironmentConfigError(
                "This pipeline uses the Spark engine; the environment needs "
                "engines.spark (runner, staging_bucket, artifact_bucket)"
            )
        provider = self.provider(spark.provider) if self.providers else None
        provider_type = provider.type if provider else NO_PROVIDER
        runners = spark_runners()
        runner = spark.runner or spark_default_runners().get(provider_type)
        if runner not in runners:
            raise EnvironmentConfigError(
                f"engines.spark.runner: {runner!r} is not a Spark runner; the "
                f"runners are {', '.join(sorted(runners))}"
            )
        if runners[runner].get("provider") and not (
            provider and provider.project and provider.region
        ):
            raise EnvironmentConfigError(
                f"The {runner} Spark runner needs engines.spark.provider (or a "
                "single provider) with a project and a region"
            )
        if spark.artifact_bucket is None and not runners[runner].get("packaged_files"):
            raise EnvironmentConfigError(
                f"The {runner} Spark runner needs engines.spark.artifact_bucket, "
                "where debussy env create uploads the job files"
            )
        return SparkSettings(
            runner=runner,
            project=provider.project if provider else None,
            region=provider.region if provider else None,
            zone=provider.zone if provider else None,
            connection_id=provider.connection_id if provider else None,
            staging_bucket=self.storage_uri(spark.staging_bucket),
            artifact_bucket=(
                self.storage_uri(spark.artifact_bucket)
                if spark.artifact_bucket is not None
                else None
            ),
            options=dict(spark.options),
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
        _check_keys(engines_config, ("spark",), f"{source}: engines")
        spark = engines_config.get("spark")
        engines = Engines(
            spark=_build(SparkEngine, spark, f"{source}: engines.spark")
            if spark
            else None
        )
        return cls(
            layers=Layers(**layers),
            providers=providers,
            warehouse=warehouse,
            engines=engines,
        )


@dataclass(frozen=True)
class SparkSettings:
    runner: str
    project: str | None
    region: str | None
    zone: str | None
    connection_id: str | None
    staging_bucket: str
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


def flat_to_layered(flat: dict) -> dict:
    """An environment in the flat layout of earlier versions, in the new
    layout. ``raw_vault_dataset`` is dropped: nothing uses it anymore."""
    flat = dict(flat)
    if "data_lakehouse_connection_id" in flat:
        flat.setdefault(
            "warehouse_connection_id", flat.pop("data_lakehouse_connection_id")
        )
    layered: dict = {}
    provider_type, flat_warehouse = _flat_layout()
    provider = {"type": provider_type}
    if flat.get("warehouse_connection_id") is not None:
        provider["connection_id"] = flat["warehouse_connection_id"]
    for key in ("project", "region", "zone"):
        if flat.get(key) is not None:
            provider[key] = flat[key]
    has_provider = len(provider) > 1
    if has_provider:
        layered["providers"] = {"main": provider}
    warehouse_type = flat.get("warehouse") or (flat_warehouse if has_provider else None)
    if warehouse_type:
        # The provider's credentials only go to the warehouse it ran then.
        layered["warehouse"] = (
            {"type": warehouse_type, "provider": "main"}
            if has_provider and warehouse_type == flat_warehouse
            else {"type": warehouse_type}
        )
    layers: dict = {}
    for name, layer_cls in LAYER_TYPES.items():
        values = {
            f.name: flat[f.name]
            for f in fields(layer_cls)
            if flat.get(f.name) is not None
        }
        if values:
            layers[name] = values
    layered["layers"] = layers
    spark = {
        key: flat[key]
        for key in ("staging_bucket", "artifact_bucket")
        if flat.get(key) is not None
    }
    if spark:
        layered["engines"] = {
            "spark": {"provider": "main", **spark} if has_provider else spark
        }
    return layered


def flat_to_layered_yaml(flat: dict) -> str:
    return yaml.safe_dump(flat_to_layered(flat), sort_keys=False)
