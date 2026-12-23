"""What the provider and engine packages declare about the environment.

The platforms' storage schemes and bucket URIs, the storage each warehouse loads from,
and the engines' sections and runners. Read from the declarations, so the environment
names no provider or engine.
"""


def storage_schemes() -> dict[str, str]:
    """Provider type -> the scheme of its storage URIs.

    The providers declare them (``STORAGE_SCHEMES`` in each provider package).
    """
    from debussy.registry.providers import declared

    return declared("STORAGE_SCHEMES")


def bucket_uri_builders() -> dict[str, str]:
    """Platform type -> the function that builds the URI of a bucket value.

    It is used when ``<scheme>://<value>`` is not enough (``BUCKET_URIS``: Azure puts
    the storage account in the URI).
    """
    from debussy.registry.providers import declared

    return declared("BUCKET_URIS")


def warehouse_load_schemes() -> dict[str, tuple[str, ...]]:
    """Warehouse type -> the storage schemes it loads from.

    ``WAREHOUSE_LOAD_SCHEMES``. A warehouse missing here loads from any (DuckDB reads through the storage root).
    """
    from debussy.registry.providers import declared

    return declared("WAREHOUSE_LOAD_SCHEMES")


def warehouse_file_types(warehouse: str | None) -> dict[str, str]:
    """ISO type name -> the ISO type its columns have in the raw vault's files.

    ``WAREHOUSE_FILE_TYPES``: the types ``warehouse`` cannot read from a file as they
    are.
    """
    from debussy.registry.providers import declared

    return declared("WAREHOUSE_FILE_TYPES").get(warehouse, {})


def warehouse_seconds(warehouse: str | None) -> int:
    """The digits of fractional seconds ``warehouse`` keeps (``WAREHOUSE_SECONDS``)."""
    from debussy.core.contracts.types import MICROSECONDS
    from debussy.registry.providers import declared

    return declared("WAREHOUSE_SECONDS").get(warehouse, MICROSECONDS)


def engine_declarations() -> dict[str, dict]:
    """Engine name -> what its ``engines.<name>`` section needs.

    The engine packages declare it (``ENVIRONMENT`` in ``debussy.engine.<package>``):

    * ``required``: the keys the section must have.
    * ``runners``: the name of the provider declaration that lists the
      engine's runners (runner -> its declaration), when the engine runs on a
      runner. ``default_runners`` names the one that gives each platform type
      its default runner.
    * ``job_files``: the module with the files of its jobs (``ARTIFACTS``,
      ``packaged_file`` and ``artifact_uri``), for runners that read them from
      the artifact bucket.
    * ``flat_keys``: the keys of the flat layout of earlier versions that
      belong to the engine (``debussy.core.config.environment.migration``).
    """
    from debussy.registry.engines import declared

    return declared("ENVIRONMENT")


def engine_runners(name: str) -> dict[str, dict]:
    """The runners of the engine ``name`` -> their declarations.

    The providers declare them; empty for an engine without runners.
    """
    from debussy.registry.providers import declared

    declaration = engine_declarations().get(name, {})
    return declared(declaration["runners"]) if "runners" in declaration else {}


def engine_default_runners(name: str) -> dict[str, str]:
    """Platform type -> the default runner of the engine ``name``."""
    from debussy.registry.providers import declared

    declaration = engine_declarations().get(name, {})
    if "default_runners" not in declaration:
        return {}
    return declared(declaration["default_runners"])
