"""The pipeline types, by the ``composition_type`` of a pipeline YAML.

The docstring of ``debussy.pipeline`` explains what a pipeline package declares. The
loader (``debussy.core.config.loading``) imports a type's classes only when it loads a
pipeline of that type.
"""

from debussy.registry import entry_points

#: The entry points of the pipeline packages.
GROUP = "debussy.pipelines"


def composition_types() -> dict[str, tuple[str, str]]:
    """The ``composition_type`` -> its (config class, composition class).

    The classes are ``"module:attribute"`` import paths.
    """
    return entry_points.declared(GROUP, "COMPOSITION_TYPES")


def renamed_composition_types() -> dict[str, str]:
    """The composition types with a new name -> that name."""
    return entry_points.declared(GROUP, "RENAMED_COMPOSITION_TYPES")
