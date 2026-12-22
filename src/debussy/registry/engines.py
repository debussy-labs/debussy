"""The engine packages, and what they declare.

The docstring of ``debussy.engine`` explains each declaration.
"""

from debussy.registry import entry_points

#: The entry points of the engine packages with declarations.
GROUP = "debussy.engines"


def declared(name: str) -> dict:
    """The ``name`` declarations of every engine package, merged."""
    return entry_points.declared(GROUP, name)
