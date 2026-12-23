"""The provider packages, and what they declare.

The docstring of ``debussy.provider`` explains each declaration.
"""

from types import ModuleType

from debussy.registry import entry_points

#: The entry points of the provider packages.
GROUP = "debussy.providers"

#: The provider whose platform ``debussy init`` proposes.
DEFAULT_PROVIDER = "gcp"

#: The provider of runs with nothing configured: local folders stand in for
#: buckets (the storage root) and a DuckDB file for the warehouse. The
#: neutral packages reach it through ``local()``, so they name no provider.
LOCAL_PROVIDER = "nocloud"

#: The database of a reverse ETL action that names none (``rdbms_type``): the only one
#: Debussy 1.x wrote to.
DEFAULT_DATABASE = "mysql"


def declared(name: str) -> dict:
    """The ``name`` declarations of every provider package, merged."""
    return entry_points.declared(GROUP, name)


def default() -> ModuleType:
    """The package of the default provider (``DEFAULT_PROVIDER``)."""
    return entry_points.load(entry_points.entries(GROUP)[DEFAULT_PROVIDER])


def local() -> ModuleType:
    """The local provider's package (``LOCAL_PROVIDER``).

    It has ``storage_root()``, ``local_uri()``, the default DuckDB and storage paths.
    """
    return entry_points.load(entry_points.entries(GROUP)[LOCAL_PROVIDER])


def missing_extra(error: BaseException) -> str | None:
    """A message naming the extra to install for a missing client library.

    It is for a ``ModuleNotFoundError`` of a client library a provider declares in
    ``EXTRAS``; else ``None``. The extra is of the distribution the provider comes from.
    When several providers use the library, Debussy's own names the extra.
    """
    if not isinstance(error, ModuleNotFoundError) or not error.name:
        return None
    library = error.name.split(".")[0]
    extras = {
        entry.dist.name: extra
        for entry in entry_points.entries(GROUP).values()
        if entry.dist
        and (extra := getattr(entry_points.load(entry), "EXTRAS", {}).get(library))
    }
    if not extras:
        return None
    distribution = "debussy" if "debussy" in extras else next(iter(extras))
    extra = extras[distribution]
    return f'No module named {error.name!r}: pip install "{distribution}[{extra}]"'
