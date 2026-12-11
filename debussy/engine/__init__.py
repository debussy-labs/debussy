"""Processing engines: the code that moves and transforms the data inside a
task, whatever orchestrator runs it and wherever the data is. One package per
engine (pandas, spark, and later polars...).

An engine that runs outside the task's process, on a runner (Spark on
Dataproc, or locally with ``spark-submit``), has an ``engines.<name>`` section
in the environment. Its package declares that section, so the core names no
engine:

* ``ENVIRONMENT``: engine name -> what the section needs
  (``debussy.core.config.environment.engine_declarations``).
* ``SCAFFOLD``: engine name -> the module with its part of a new environment
  file (defaults and the questions that change them, ``debussy init``)
  (``debussy.core.config.environment.scaffold``).

Engines that run in the task's process, such as pandas, declare nothing.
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
