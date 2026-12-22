"""The engine packages, and what they declare.

The docstring of ``debussy.engine`` explains each declaration.
"""

from importlib import import_module

#: The engine packages with declarations, in order.
ENGINE_PACKAGES = ("debussy.engine.spark",)


def declared(name: str) -> dict:
    """The ``name`` declarations of every engine package, merged."""
    merged: dict = {}
    for package in ENGINE_PACKAGES:
        merged.update(getattr(import_module(package), name, {}))
    return merged
