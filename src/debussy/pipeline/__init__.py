"""The pipeline types Debussy ships, one package each.

A pipeline package is in the entry points ``debussy.pipelines``, and declares in its
``__init__``:

* ``COMPOSITION_TYPES``: the ``composition_type`` of a pipeline YAML -> its (config
  class, composition class), as ``"module:attribute"`` import paths. A composition class
  has an ``auto_play()`` method that builds its workflow.
* ``RENAMED_COMPOSITION_TYPES``: a type of an earlier version -> its name today, for the
  error of a pipeline that still has the old one.

``COMPOSITION_TYPES`` of this package is every installed type, merged.
"""


def __getattr__(name: str) -> dict[str, tuple[str, str]]:
    if name == "COMPOSITION_TYPES":
        from debussy.registry.pipelines import composition_types

        return composition_types()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
