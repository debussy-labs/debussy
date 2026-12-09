"""Environment files in the flat layout of earlier versions (Debussy 1.x and
the 2.0 pre-releases), and the same values in the current layout.

Loading a flat environment fails with the converted file in the message
(``ConfigEnvironment.load_from_dict``).
"""

from dataclasses import fields

import yaml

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
    """The provider type and warehouse of the flat layout of earlier versions
    (``FLAT_LAYOUT``, declared by the provider they ran on)."""
    from debussy.provider import declared

    layout = declared("FLAT_LAYOUT")
    return layout["provider"], layout["warehouse"]


def flat_to_layered(flat: dict) -> dict:
    """An environment in the flat layout of earlier versions, in the new
    layout. ``raw_vault_dataset`` is dropped: nothing uses it anymore."""
    flat = dict(flat)
    if "data_lakehouse_connection_id" in flat:
        flat.setdefault(
            "warehouse_connection_id", flat.pop("data_lakehouse_connection_id")
        )
    layered: dict = {}
    provider_type, flat_warehouse = _flat_layout()
    provider = {"type": provider_type}
    if flat.get("warehouse_connection_id") is not None:
        provider["connection_id"] = flat["warehouse_connection_id"]
    for key in ("project", "region", "zone"):
        if flat.get(key) is not None:
            provider[key] = flat[key]
    has_provider = len(provider) > 1
    if has_provider:
        layered["providers"] = {"main": provider}
    warehouse_type = flat.get("warehouse") or (flat_warehouse if has_provider else None)
    if warehouse_type:
        # The provider's credentials only go to the warehouse it ran then.
        layered["warehouse"] = (
            {"type": warehouse_type, "provider": "main"}
            if has_provider and warehouse_type == flat_warehouse
            else {"type": warehouse_type}
        )
    from debussy.core.config.environment.environment import (
        LAYER_TYPES,
        engine_declarations,
    )

    layers: dict = {}
    for name, layer_cls in LAYER_TYPES.items():
        values = {
            f.name: flat[f.name]
            for f in fields(layer_cls)
            if flat.get(f.name) is not None
        }
        if values:
            layers[name] = values
    layered["layers"] = layers
    engines = {}
    for name, declaration in engine_declarations().items():
        values = {
            key: flat[key]
            for key in declaration.get("flat_keys", ())
            if flat.get(key) is not None
        }
        if values:
            engines[name] = {"provider": "main", **values} if has_provider else values
    if engines:
        layered["engines"] = engines
    return layered


def flat_to_layered_yaml(flat: dict) -> str:
    return yaml.safe_dump(flat_to_layered(flat), sort_keys=False)
