"""The provider packages, and what they declare.

The docstring of ``debussy.provider`` explains each declaration.
"""

from importlib import import_module

#: Every provider package.
PROVIDER_PACKAGES = (
    "debussy.provider.cloud.gcp",
    "debussy.provider.cloud.aws",
    "debussy.provider.cloud.azure",
    "debussy.provider.transfer.sftp",
    "debussy.provider.cloud.nocloud",
    "debussy.provider.platform.actian",
)

#: The provider of runs with nothing configured: local folders stand in for
#: buckets (the storage root) and a DuckDB file for the warehouse. The
#: neutral packages reach it through ``local()``, so they name no provider.
LOCAL_PROVIDER = "debussy.provider.cloud.nocloud"


def declared(name: str) -> dict:
    """The ``name`` declarations of every provider package, merged."""
    merged: dict = {}
    for package in PROVIDER_PACKAGES:
        merged.update(getattr(import_module(package), name, {}))
    return merged


def local():
    """The local provider's package (``LOCAL_PROVIDER``).

    It has ``storage_root()``, ``local_uri()``, the default DuckDB and storage paths.
    """
    return import_module(LOCAL_PROVIDER)


def missing_extra(error: BaseException) -> str | None:
    """A message naming the extra to install for a missing client library.

    It is for a ``ModuleNotFoundError`` of a client library a provider declares in
    ``EXTRAS``; else ``None``.
    """
    if not isinstance(error, ModuleNotFoundError) or not error.name:
        return None
    extra = declared("EXTRAS").get(error.name.split(".")[0])
    if extra is None:
        return None
    return f'No module named {error.name!r}: pip install "debussy[{extra}]"'
