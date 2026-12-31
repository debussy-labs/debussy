"""Reads the sections of a model, and refuses what they do not have.

A misspelled key would give a table without a column, or a join that is missing, and no
error: every section is checked, and the message says where the mistake is.
"""

import re
from collections.abc import Iterable, Mapping

#: The names a model gives: they become parts of table and column names.
_NAME = re.compile(r"[a-z_][a-z0-9_]*")


def section(values: Mapping, key: str, where: str = "", any_name: bool = False) -> dict:
    """The mapping of names in ``values[key]``, or an empty one.

    With ``any_name``, the names are of what already exists, such as raw tables.
    """
    found = values.get(key)
    if found is None:
        return {}
    if not isinstance(found, dict):
        raise ValueError(f"{where}{key} must be a mapping of names")
    for name in found:
        if any_name:
            text(name, f"{where}{key}")
        elif not isinstance(name, str) or not _NAME.fullmatch(name):
            raise ValueError(
                f"{where}{key}: {name!r} must have only lower case letters, digits "
                "and _, and not begin with a digit"
            )
    return found


def fields(values, where: str, required: Iterable[str], optional=()) -> dict:
    """``values``, a mapping with the ``required`` keys and maybe the ``optional``."""
    if values is None:
        values = {}
    if not isinstance(values, dict):
        raise ValueError(f"{where} must be a mapping")
    required = tuple(required)
    if unknown := [str(key) for key in values if key not in (*required, *optional)]:
        raise ValueError(f"{where}: unknown keys {', '.join(sorted(unknown))}")
    if missing := [key for key in required if not values.get(key)]:
        raise ValueError(f"{where}: {', '.join(missing)} is required")
    return dict(values)


def names(value, where: str) -> tuple[str, ...]:
    """A list of names, with none twice."""
    if not isinstance(value, list) or not all(isinstance(name, str) for name in value):
        raise ValueError(f"{where} must be a list of names")
    if repeated := sorted({name for name in value if value.count(name) > 1}):
        raise ValueError(f"{where} has {', '.join(repeated)} more than once")
    return tuple(value)


def text(value, where: str) -> str:
    """A name in the YAML, such as a column's."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{where} must be a name, not {value!r}")
    return value


def columns(value, where: str) -> dict[str, str]:
    """Columns as a list, or as ``{new name: column}`` -> the new name of each one."""
    if isinstance(value, dict):
        found = {text(new, where): text(old, where) for new, old in value.items()}
    else:
        found = {name: name for name in names(value, where)}
    if not found:
        raise ValueError(f"{where} is empty")
    return found


def one_of(name: str, known: Iterable[str], where: str) -> str:
    """``name``, when it is in ``known``."""
    known = list(known)
    if name not in known:
        raise ValueError(f"{where}: {name!r} is not one of {', '.join(known) or '-'}")
    return name
