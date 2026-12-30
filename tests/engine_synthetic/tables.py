"""Movements for the tests of the synthetic data engine."""

import copy

CREATED = {"name": "created_at", "type": "TIMESTAMP", "generator": {"created_at": {}}}
UPDATED = {"name": "updated_at", "type": "TIMESTAMP", "generator": {"updated_at": {}}}


def column(name: str, kind: str, generator: dict, **more) -> dict:
    return {"name": name, "type": kind, "generator": generator, **more}


def table(name: str = "things", columns=(), volume=None, **more) -> dict:
    """A movement with the key ``<name>_id``, ``columns``, and both times."""
    return copy.deepcopy(
        {
            "name": name,
            "primary_key": [f"{name}_id"],
            "volume": volume or {"initial": 100},
            "columns": [
                column(f"{name}_id", "BIGINT", {"sequence": {}}),
                *columns,
                CREATED,
                UPDATED,
            ],
            **more,
        }
    )


def child(parent: str, name: str = "children", reference=None, **more) -> dict:
    """A movement whose column ``<parent>_id`` references ``parent``."""
    return table(
        name,
        [column(f"{parent}_id", "BIGINT", {"reference": reference or {}})],
        foreign_keys=[
            {
                "columns": [f"{parent}_id"],
                "references": {"movement": parent, "columns": [f"{parent}_id"]},
            }
        ],
        **more,
    )
