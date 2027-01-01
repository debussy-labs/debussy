"""Checks of the keys of an environment file."""

import re
from dataclasses import MISSING, fields

#: The name of an environment: it is read in logs, paths and variables.
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")


class EnvironmentConfigError(ValueError):
    """An environment that cannot be loaded."""


def check_name(name, where: str) -> None:
    """Refuse an environment with no ``name``, or one that is not a plain word."""
    if name is None or name == "":
        raise EnvironmentConfigError(
            f"{where}: name is required, such as name: production"
        )
    if not isinstance(name, str) or not _NAME.fullmatch(name):
        raise EnvironmentConfigError(
            f"{where}: name: {name!r} must be a text of letters, digits, '_', '-' "
            "and '.', which starts with a letter or digit"
        )


def check_keys(values: dict, allowed, where: str) -> None:
    if not isinstance(values, dict):
        raise EnvironmentConfigError(f"{where} must be a mapping")
    unknown = sorted(values.keys() - set(allowed))
    if unknown:
        raise EnvironmentConfigError(
            f"{where}: unknown keys {', '.join(unknown)} "
            f"(valid keys: {', '.join(allowed)})"
        )


def build_section(cls, values, where: str):
    values = values or {}
    names = [f.name for f in fields(cls)]
    check_keys(values, names, where)
    required = [
        f.name
        for f in fields(cls)
        if f.default is MISSING and f.default_factory is MISSING
    ]
    missing = [name for name in required if name not in values]
    if missing:
        raise EnvironmentConfigError(f"{where}: missing {', '.join(missing)}")
    return cls(**values)
