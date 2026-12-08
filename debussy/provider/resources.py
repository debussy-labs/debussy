"""The buckets and schemas an environment names: whether they exist, and
creating the missing ones (``debussy env check`` and ``debussy env create``).

The environment's buckets (landing, raw vault, reverse ETL, and the Spark
buckets when set) and the warehouse schemas of its layers (raw, trusted,
refined, reverse ETL, temp) are the resources. Only the bucket itself is a
resource: a prefix inside it is a folder that a write creates.

Each provider says how to check and create them:

* buckets: ``BUCKETS`` in the provider package, URI scheme -> a module with
  ``bucket_exists(bucket, connection_id)`` and
  ``create_bucket(bucket, connection_id, location, project)``;
* schemas: the warehouse module (``WAREHOUSES``) may define
  ``schema_exists(catalog, schema, connection_id, location)`` and
  ``create_schema(...)``.

A local path is a folder, created with its parents. With a storage root set
(``debussy.provider.nocloud``), ``gs://`` URIs are folders under it.

Nothing here changes or deletes what exists: creating is only for what is
missing.
"""

from collections.abc import Callable
from dataclasses import dataclass, field
from importlib import import_module
from pathlib import Path

from debussy.core.config.config_environment import BUCKET_KEYS, ConfigEnvironment
from debussy.core.warehouse import configured_warehouse
from debussy.provider import declared, nocloud, warehouses

#: The environment keys that name a warehouse schema, in TRACER order.
SCHEMA_KEYS = (
    "raw_dataset",
    "trusted_dataset",
    "refined_dataset",
    "reverse_etl_dataset",
    "temp_dataset",
)

OK, MISSING, UNKNOWN = "ok", "missing", "unknown"


@dataclass
class Resource:
    """A bucket or schema, the environment keys that name it, and how to
    check and create it. ``state`` is ``ok``, ``missing`` or ``unknown`` (it
    could not be checked: ``error`` says why)."""

    kind: str
    name: str
    keys: list[str] = field(default_factory=list)
    exists: Callable[[], bool] | None = None
    create: Callable[[], object] | None = None
    state: str = UNKNOWN
    error: str | None = None

    def check(self) -> str:
        if self.exists is None:
            self.state, self.error = UNKNOWN, self.error or "cannot be checked"
            return self.state
        try:
            self.state = OK if self.exists() else MISSING
            self.error = None
        except Exception as error:  # credentials, permissions, network
            # The first sentence: client errors can run for a paragraph.
            message = str(error).split(". ")[0].splitlines()[0] if str(error) else ""
            self.state, self.error = UNKNOWN, f"{type(error).__name__}: {message}"
        return self.state


def _folder(path: Path, keys: list[str]) -> Resource:
    path = Path(path).expanduser()
    return Resource(
        "folder",
        str(path),
        keys,
        exists=path.is_dir,
        create=lambda: path.mkdir(parents=True, exist_ok=True),
    )


def _bucket(environment: ConfigEnvironment, uri: str, keys: list[str]) -> Resource:
    scheme, separator, rest = uri.partition("://")
    if not separator:
        return _folder(Path(uri), keys)
    if nocloud.storage_root() is not None and scheme == "gs":
        return _folder(Path(nocloud.local_uri(uri)), keys)
    bucket = rest.split("/", 1)[0]
    name = f"{scheme}://{bucket}"
    module_path = declared("BUCKETS").get(scheme)
    if module_path is None:
        return Resource("bucket", name, keys, error=f"no provider handles {scheme}://")
    module = import_module(module_path)
    provider = environment.provider_for_uri(uri)
    connection_id = environment.storage_connection_id(uri)
    location = provider.region if provider else None
    project = provider.project if provider else None
    return Resource(
        "bucket",
        name,
        keys,
        exists=lambda: module.bucket_exists(bucket, connection_id=connection_id),
        create=lambda: module.create_bucket(
            bucket, connection_id=connection_id, location=location, project=project
        ),
    )


def bucket_resources(environment: ConfigEnvironment) -> list[Resource]:
    """One resource per bucket (or folder), with every key that uses it."""
    uris: dict[str, list[str]] = {}
    for key in BUCKET_KEYS:
        try:
            value = getattr(environment, key)
        except Exception:  # the Spark buckets when there is no Spark engine
            continue
        if value:
            uris.setdefault(value, []).append(key)
    resources: dict[str, Resource] = {}
    for uri, keys in uris.items():
        resource = _bucket(environment, uri, keys)
        if resource.name in resources:
            resources[resource.name].keys.extend(keys)
        else:
            resources[resource.name] = resource
    return list(resources.values())


def schema_resources(environment: ConfigEnvironment) -> list[Resource]:
    """One resource per warehouse schema the layers name."""
    name = configured_warehouse() or (
        environment.warehouse.type if environment.warehouse else None
    )
    if name is None:
        return [Resource("schema", "(no warehouse)", error="no warehouse configured")]
    module = warehouses.implementation(name)
    catalog = environment.catalog
    connection_id = environment.warehouse_connection_id
    provider = environment.warehouse_provider
    location = provider.region if provider else None
    exists = getattr(module, "schema_exists", None)
    create = getattr(module, "create_schema", None)
    resources: dict[str, Resource] = {}
    for key in SCHEMA_KEYS:
        schema = getattr(environment, key)
        if not schema:
            continue
        label = schema if name == "duckdb" else f"{catalog}.{schema}"
        if label in resources:
            resources[label].keys.append(key)
            continue
        resources[label] = Resource(
            "schema",
            label,
            [key],
            exists=exists
            and (
                lambda schema=schema: exists(
                    catalog, schema, connection_id=connection_id, location=location
                )
            ),
            create=create
            and (
                lambda schema=schema: create(
                    catalog, schema, connection_id=connection_id, location=location
                )
            ),
            error=None if exists else f"the {name} warehouse cannot check schemas",
        )
    return list(resources.values())


def environment_resources(environment: ConfigEnvironment) -> list[Resource]:
    """The buckets and schemas of the environment, not yet checked."""
    return bucket_resources(environment) + schema_resources(environment)
