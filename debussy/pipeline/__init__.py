"""The pipeline types Debussy ships, one package each.

``COMPOSITION_TYPES`` (``debussy.registry.pipelines``) maps the ``composition_type`` of a
pipeline YAML to its config and composition classes.
"""

from debussy.registry.pipelines import COMPOSITION_TYPES

__all__ = ["COMPOSITION_TYPES"]
