"""The buckets and schemas an environment names.

It tells whether they exist, and creates the missing ones (``debussy env check`` and
``debussy env create``).

The environment's buckets (landing, raw vault, reverse ETL, and the Spark
buckets when set) and the warehouse schemas of its layers (raw, trusted,
refined, reverse ETL, temp) are the resources. Only the bucket itself is a
resource: a prefix inside it is a folder that a write creates.

With a Spark engine, three more (``spark_resources``):

* the Spark job files (``debussy.engine.spark.ARTIFACTS``), uploaded to
  ``{artifact_bucket}/debussy/<version>/spark/``, unless the runner uses the
  installed package's files (the local runner);
* the folder of the staged credentials,
  ``{staging_bucket}/debussy/credentials/`` (``debussy.connections.staged``);
* a lifecycle rule of the staging bucket that deletes the credentials files
  (``debussy/credentials/...json``) one day after they are written, in case a
  run stops before its cleanup task. The folder's own marker does not end in
  ``.json``, so the rule keeps it.

Each provider says how to check and create them:

* buckets: ``BUCKETS`` in the provider package, URI scheme -> a module with
  ``bucket_exists(bucket, connection_id)`` and
  ``create_bucket(bucket, connection_id, location, project)``;
* files and lifecycle rules, in the same bucket module, optionally:
  ``object_exists(uri, connection_id)``, ``upload(uri, data, connection_id)``,
  ``expiry_days(bucket, prefix, suffix, connection_id)`` and
  ``set_expiry(bucket, prefix, suffix, days, connection_id)``;
* schemas: the warehouse module (``WAREHOUSES``) may define
  ``schema_exists(catalog, schema, connection_id, location)`` and
  ``create_schema(...)``, and ``QUALIFIED_SCHEMAS = False`` when its schemas
  are shown without the catalog.

A local path is a folder, created with its parents. With a storage root set
(the local provider, ``debussy.registry.providers.local()``), cloud URIs are folders
under it.

Nothing here changes or deletes what exists: creating is only for what is
missing. The one exception is Debussy's own lifecycle rule, replaced when
its age differs.
"""

from collections.abc import Callable
from dataclasses import dataclass, field
from importlib import import_module
from pathlib import Path

from debussy.core.config.environment import BUCKET_KEYS, ConfigEnvironment
from debussy.registry.providers import declared, local
from debussy.routing import warehouse as warehouses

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
    """A bucket or schema, with the environment keys that name it.

    It also has how to check and create it. ``state`` is ``ok``, ``missing`` or
    ``unknown`` (it could not be checked: ``error`` says why).
    """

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
    if local().storage_root() is not None:
        return _folder(Path(local().local_uri(uri)), keys)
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
        except Exception:  # noqa: S112 - the Spark buckets when there is no Spark engine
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
    name = warehouses.configured_warehouse() or (
        environment.warehouse.type if environment.warehouse else None
    )
    if name is None:
        return [Resource("schema", "(no warehouse)", error="no warehouse configured")]
    module = warehouses.implementation(name)
    catalog = environment.catalog
    connection_id = environment.warehouse_connection_id
    provider = environment.warehouse_provider
    location = provider.region if provider else None
    qualified = getattr(module, "QUALIFIED_SCHEMAS", True)
    exists = getattr(module, "schema_exists", None)
    create = getattr(module, "create_schema", None)
    resources: dict[str, Resource] = {}
    for key in SCHEMA_KEYS:
        schema = getattr(environment, key)
        if not schema:
            continue
        label = f"{catalog}.{schema}" if qualified else schema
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


#: Days after which the staging bucket's lifecycle deletes staged credentials.
CREDENTIALS_EXPIRY_DAYS = 1


def _is_local(uri: str) -> bool:
    """Whether ``uri`` is a local path, or mapped to one by a storage root."""
    return "://" not in uri or local().storage_root() is not None


def _split_uri(uri: str) -> tuple[str, str, str]:
    """The scheme, bucket and object name of ``<scheme>://<bucket>/<name>``."""
    scheme, _, rest = uri.partition("://")
    bucket, _, name = rest.partition("/")
    return scheme, bucket, name


def _local_file(path: Path, data: bytes, keys: list[str]) -> Resource:
    def create():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    return Resource("file", str(path), keys, exists=path.is_file, create=create)


def _file(environment, uri: str, data: bytes, keys: list[str]) -> Resource:
    """A file the environment needs, such as a Spark job."""
    if _is_local(uri):
        return _local_file(Path(local().local_uri(uri)).expanduser(), data, keys)
    module = _bucket_module(uri)
    if module is None or not hasattr(module, "object_exists"):
        return Resource("file", uri, keys, error="the provider cannot check files")
    connection_id = environment.storage_connection_id(uri)
    return Resource(
        "file",
        uri,
        keys,
        exists=lambda: module.object_exists(uri, connection_id=connection_id),
        create=lambda: module.upload(uri, data, connection_id),
    )


def _bucket_module(uri: str):
    path = declared("BUCKETS").get(uri.partition("://")[0])
    return import_module(path) if path else None


def _expiry(environment, folder: str, suffix: str, keys: list[str]) -> list[Resource]:
    """A lifecycle rule that deletes ``<folder>/...<suffix>`` files.

    It deletes them after ``CREDENTIALS_EXPIRY_DAYS``; none for a local folder.
    """
    if _is_local(folder):
        return []
    scheme, bucket, name = _split_uri(folder)
    prefix = f"{name}/"
    label = f"{scheme}://{bucket} deletes {prefix}*{suffix} after 1 day"
    module = _bucket_module(folder)
    if module is None or not hasattr(module, "expiry_days"):
        return [Resource("rule", label, keys, error="the provider has no lifecycle")]
    connection_id = environment.storage_connection_id(folder)
    days = CREDENTIALS_EXPIRY_DAYS
    return [
        Resource(
            "rule",
            label,
            keys,
            exists=lambda: (
                module.expiry_days(bucket, prefix, suffix, connection_id=connection_id)
                == days
            ),
            create=lambda: module.set_expiry(
                bucket, prefix, suffix, days, connection_id=connection_id
            ),
        )
    ]


def spark_resources(environment: ConfigEnvironment) -> list[Resource]:
    """The Spark job files, the staged credentials' folder and its lifecycle rule.

    They are there when the environment has a Spark engine.
    """
    if environment.engines.get("spark") is None:
        return []
    from debussy.core.config.environment import engine_declarations, engine_runners
    from debussy.core.contracts.actions.credentials import CREDENTIALS_FOLDER

    try:
        spark = environment.engine("spark")
    except Exception as error:
        return [Resource("spark", "engines.spark", ["engines.spark"], error=str(error))]
    found = []
    if not engine_runners("spark")[spark.runner].get("packaged_files"):
        jobs = import_module(engine_declarations()["spark"]["job_files"])
        for name in jobs.ARTIFACTS:
            data = Path(jobs.packaged_file(name)).read_bytes()
            uri = jobs.artifact_uri(spark.artifact_bucket, name)
            found.append(_file(environment, uri, data, ["artifact_bucket"]))
    folder = f"{spark.staging_bucket}/{CREDENTIALS_FOLDER}"
    if _is_local(folder):
        found.append(_folder(Path(local().local_uri(folder)), ["staging_bucket"]))
    else:  # an empty object named like the folder, its marker
        found.append(_file(environment, f"{folder}/", b"", ["staging_bucket"]))
    found += _expiry(environment, folder, ".json", ["staging_bucket"])
    return found


def environment_resources(environment: ConfigEnvironment) -> list[Resource]:
    """The buckets, the Spark engine's files and the schemas of the environment.

    They are not yet checked, in the order they are created.
    """
    return (
        bucket_resources(environment)
        + spark_resources(environment)
        + schema_resources(environment)
    )
