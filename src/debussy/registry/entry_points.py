"""The packages of each kind this environment has, from the entry points of what is installed.

A distribution, ``debussy`` or another one, names its packages in the
``[project.entry-points."<group>"]`` tables of its ``pyproject.toml``: a name -> the
import path of a package or module. Debussy's own are read the same way as anyone
else's, so there is one way to add a provider, an engine or a pipeline type.

They come from the metadata of the installed distributions, so a clone is installed
again (``uv pip install -e .``) after its entry points change.
"""

from functools import lru_cache
from importlib import metadata
from types import ModuleType
from typing import Any


def _distribution(entry: metadata.EntryPoint) -> str:
    return entry.dist.name if entry.dist else "an unknown distribution"


@lru_cache
def entries(group: str) -> dict[str, metadata.EntryPoint]:
    """The entry points of ``group``, by name, in alphabetical order.

    A name that two distributions give is an error: neither replaces the other.
    """
    found: dict[str, metadata.EntryPoint] = {}
    for entry in metadata.entry_points(group=group):
        if entry.name in found:
            raise ValueError(
                f"Two installed packages name {entry.name!r} in the entry points "
                f"{group!r}: {_distribution(found[entry.name])} and "
                f"{_distribution(entry)}. Uninstall one of them."
            )
        found[entry.name] = entry
    if not found:
        raise ImportError(
            f"No installed package has entry points {group!r}, not even debussy: "
            "install it again (in a clone, uv pip install -e .)"
        )
    return dict(sorted(found.items()))


def load(entry: metadata.EntryPoint) -> ModuleType:
    """The package or module an entry point names."""
    try:
        return entry.load()
    except ImportError as error:
        raise ImportError(
            f"Cannot import {entry.value}, which {_distribution(entry)} names in the "
            f"entry points {entry.group!r}: {error}",
            name=error.name,
        ) from error


def declarations(group: str, name: str) -> dict[Any, tuple[Any, ModuleType]]:
    """The ``name`` declarations of the packages of ``group``: key -> (value, package).

    A key that two packages declare is an error.
    """
    found: dict[Any, tuple[Any, ModuleType]] = {}
    for entry in entries(group).values():
        package = load(entry)
        for key, value in getattr(package, name, {}).items():
            if key in found:
                raise ValueError(
                    f"{found[key][1].__name__} and {package.__name__} both declare "
                    f"{key!r} in {name}"
                )
            found[key] = (value, package)
    return found


def declared(group: str, name: str) -> dict:
    """The ``name`` declarations of the packages of ``group``, merged."""
    return {key: value for key, (value, _) in declarations(group, name).items()}
