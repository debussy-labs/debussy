"""Environment files of earlier versions, and the same values in the current layout.

The layouts of earlier versions:

* the flat layout of Debussy 1.x and 2.0.0rc1 (``flat_to_layered``, which
  ``debussy migrate`` also uses);
* the layout of the later 2.0 pre-releases, with the platform's cloud as an
  entry of ``providers`` and buckets with a scheme (``providers_to_platform``).

Loading either fails with the converted file in the message
(``ConfigEnvironment.load_from_dict``).
"""

from dataclasses import fields

import yaml

from debussy.core.config.environment.declarations import engine_declarations
from debussy.core.config.environment.layers import BUCKET_KEYS, LAYER_TYPES

#: The name of a converted environment that has no project: the old layouts had no name.
DEFAULT_NAME = "default"

#: Top-level keys of the flat layout of Debussy 1.x and the 2.0 pre-releases.
FLAT_KEYS = frozenset(
    {
        "project",
        "region",
        "zone",
        "artifact_bucket",
        "reverse_etl_bucket",
        "raw_vault_bucket",
        "staging_bucket",
        "landing_bucket",
        "raw_vault_dataset",
        "raw_dataset",
        "trusted_dataset",
        "reverse_etl_dataset",
        "temp_dataset",
        "warehouse_connection_id",
        "data_lakehouse_connection_id",
    }
)


def _flat_layout() -> tuple[str, str]:
    """The provider type and warehouse of the flat layout of earlier versions.

    ``FLAT_LAYOUT``, declared by the provider they ran on.
    """
    from debussy.registry.providers import declared

    layout = declared("FLAT_LAYOUT")
    return layout["provider"], layout["warehouse"]


def flat_to_layered(flat: dict) -> dict:
    """An environment in the flat layout of earlier versions, in the new layout.

    Its name is the project, since the flat layout has none. ``raw_vault_dataset`` is
    dropped: nothing uses it anymore.
    """
    flat = dict(flat)
    if "data_lakehouse_connection_id" in flat:
        flat.setdefault(
            "warehouse_connection_id", flat.pop("data_lakehouse_connection_id")
        )
    layered: dict = {"name": flat.get("project") or DEFAULT_NAME}
    provider_type, flat_warehouse = _flat_layout()
    platform = {"type": provider_type}
    if flat.get("warehouse_connection_id") is not None:
        platform["connection_id"] = flat["warehouse_connection_id"]
    for key in ("project", "region", "zone"):
        if flat.get(key) is not None:
            platform[key] = flat[key]
    has_platform = len(platform) > 1
    if has_platform:
        layered["platform"] = platform
    warehouse_type = flat.get("warehouse") or (flat_warehouse if has_platform else None)
    if warehouse_type:
        layered["warehouse"] = {"type": warehouse_type}

    layers: dict = {}
    for name, layer_cls in LAYER_TYPES.items():
        values = {
            f.name: flat[f.name]
            for f in fields(layer_cls)
            if flat.get(f.name) is not None
        }
        if values:
            layers[name] = values
    layered["layers"] = _without_schemes(layers)
    engines = {}
    for name, declaration in engine_declarations().items():
        values = {
            key: flat[key]
            for key in declaration.get("flat_keys", ())
            if flat.get(key) is not None
        }
        if values:
            engines[name] = values
    if engines:
        layered["engines"] = _without_schemes(engines)
    return layered


def _without_schemes(sections: dict) -> dict:
    """The sections with their bucket values written without a scheme."""
    return {
        name: {
            key: value.partition("://")[2]
            if key in BUCKET_KEYS and isinstance(value, str) and "://" in value
            else value
            for key, value in (values or {}).items()
        }
        for name, values in sections.items()
    }


def is_providers_layout(environment: dict) -> bool:
    """Whether an environment uses the layout of the 2.0 pre-releases.

    That is, the platform's cloud as an entry of ``providers`` (named by
    ``warehouse.provider`` or ``engines.<name>.provider``, or the provider of a
    warehouse that needs a cloud), or buckets written with a scheme.
    """
    from debussy.core.config.environment.declarations import (
        warehouse_load_schemes,
    )

    if "platform" in environment or not environment.get("providers"):
        return False
    warehouse = environment.get("warehouse")
    if isinstance(warehouse, dict) and "provider" in warehouse:
        return True
    engines = environment.get("engines") or {}
    if any(isinstance(e, dict) and "provider" in e for e in engines.values()):
        return True
    kind = warehouse.get("type") if isinstance(warehouse, dict) else warehouse
    return kind in warehouse_load_schemes() or _has_schemes(environment)


def _has_schemes(environment: dict) -> bool:

    sections = [*(environment.get("layers") or {}).values()]
    sections += [*(environment.get("engines") or {}).values()]
    return any(
        isinstance(value, str) and "://" in value
        for section in sections
        if isinstance(section, dict)
        for key, value in section.items()
        if key in BUCKET_KEYS
    )


def providers_to_platform(environment: dict) -> dict:
    """An environment in the layout of the 2.0 pre-releases, in the new layout.

    The provider the warehouse or the engines named (else the only provider) becomes
    ``platform``, the others stay in ``providers``, and buckets lose their scheme.
    """
    environment = dict(environment)
    providers = dict(environment.pop("providers", None) or {})
    warehouse = environment.get("warehouse")
    engines = environment.get("engines") or {}
    names = [warehouse.get("provider")] if isinstance(warehouse, dict) else []
    names += [e.get("provider") for e in engines.values() if isinstance(e, dict)]
    names = [name for name in names if name]
    if not names and len(providers) == 1:
        names = list(providers)
    platform = providers.pop(names[0], None) if names else None
    project = (platform or {}).get("project")
    converted: dict = {"name": environment.get("name") or project or DEFAULT_NAME}
    if platform is not None:
        converted["platform"] = platform
    if providers:
        converted["providers"] = providers
    if isinstance(warehouse, dict):
        converted["warehouse"] = {k: v for k, v in warehouse.items() if k != "provider"}
    elif warehouse is not None:
        converted["warehouse"] = warehouse
    if "layers" in environment:
        converted["layers"] = _without_schemes(environment["layers"] or {})
    if engines:
        converted["engines"] = _without_schemes(
            {
                name: {k: v for k, v in (values or {}).items() if k != "provider"}
                for name, values in engines.items()
            }
        )
    return converted


def providers_to_platform_yaml(environment: dict) -> str:
    return yaml.safe_dump(providers_to_platform(environment), sort_keys=False)


def flat_to_layered_yaml(flat: dict) -> str:
    return yaml.safe_dump(flat_to_layered(flat), sort_keys=False)
