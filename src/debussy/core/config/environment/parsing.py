"""Checks of the keys of an environment file."""

from dataclasses import MISSING, fields


class EnvironmentConfigError(ValueError):
    """An environment that cannot be loaded."""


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
