"""Table definitions in ISO SQL column types (``type_system: iso``).

A definition is a YAML file with ``fields``, or the mapping under a movement's
``raw_table_definition`` in a pipeline file. Only its ``data_type`` values and the new
``type_system`` line change; the comments stay. The result is parsed again and compared
with the types the old one had, so a definition written in a way these text edits do
not follow is left as it is and reported.
"""

import copy
import re
from collections.abc import Iterator
from pathlib import Path

import yaml

from debussy.application.migrate.pipelines import Migrated
from debussy.core.contracts import types

CHANGE = "column types in ISO SQL (type_system: iso)"
#: A ``data_type`` key and its value, in block or flow style.
_DATA_TYPE = re.compile(
    r"""(?P<key>(?:^|[\s{,-])["']?data_type["']?\s*:\s*)"""
    r"""(?P<quote>["']?)(?P<type>[A-Za-z][A-Za-z0-9]*)(?P=quote)(?=\s*(?:$|[,}#]|\s))"""
)
_KEY = re.compile(r"^(?P<indent>\s*)(?P<item>-\s+)?raw_table_definition\s*:\s*(#.*)?$")


def _load(text: str):
    try:
        return yaml.safe_load(text)
    except yaml.YAMLError:
        return None


def _is_old(definition) -> bool:
    """Whether ``definition`` is a table definition without a ``type_system``."""
    fields = definition.get("fields") if isinstance(definition, dict) else None
    return (
        isinstance(fields, list)
        and any(isinstance(field, dict) and "data_type" in field for field in fields)
        and "type_system" not in definition
    )


def is_table_definition(text: str) -> bool:
    """Whether the YAML ``text`` is a table definition ``debussy migrate`` rewrites."""
    return "data_type" in text and _is_old(_load(text))


def _iso_fields(fields: list) -> None:
    system = types.default_type_system_name()
    for field in fields:
        field["data_type"] = types.iso_name(field["data_type"], system)
        if field.get("fields"):
            _iso_fields(field["fields"])


def _inline(document) -> Iterator[dict]:
    """The old definitions written inside a pipeline's movements."""
    if isinstance(document, dict):
        for key, value in document.items():
            if key == "raw_table_definition" and _is_old(value):
                yield value
            else:
                yield from _inline(value)
    elif isinstance(document, list):
        for value in document:
            yield from _inline(value)


def _rewrite_line(line: str) -> str:
    system = types.default_type_system_name()

    def replace(match: re.Match) -> str:
        try:
            iso = types.iso_name(match["type"], system)
        except ValueError:
            return match[0]
        # A comma ends the value in flow style.
        quote = match["quote"] or ('"' if "," in iso and "{" in line else "")
        return f"{match['key']}{quote}{iso}{quote}"

    return _DATA_TYPE.sub(replace, line)


def _content(line: str) -> bool:
    return bool(line.strip()) and not line.lstrip().startswith("#")


def _indent(line: str) -> int:
    return len(line) - len(line.lstrip())


def _rewrite_block(lines: list[str]) -> list[str]:
    """The lines of one definition, with ``type_system`` before its first key."""
    first = next(n for n, line in enumerate(lines) if _content(line))
    while lines[first].startswith(("---", "%")):
        first += 1
    margin = " " * _indent(lines[first])
    return [
        *lines[:first],
        f"{margin}type_system: {types.ISO}\n",
        *(_rewrite_line(line) for line in lines[first:]),
    ]


def _rewrite_inline(lines: list[str]) -> list[str]:
    result, number = [], 0
    while number < len(lines):
        match = _KEY.match(lines[number].rstrip("\n"))
        result.append(lines[number])
        number += 1
        if not match:
            continue
        key = len(match["indent"]) + len(match["item"] or "")
        end = number
        while end < len(lines) and (
            not _content(lines[end]) or _indent(lines[end]) > key
        ):
            end += 1
        block = lines[number:end]
        definition = _load("".join(block))
        result += _rewrite_block(block) if _is_old(definition) else block
        number = end
    return result


def migrate_table_types(migrated: Migrated) -> Migrated:
    """Rewrite the definitions in ``migrated.new``, a definition or a pipeline."""
    old = _load(migrated.new)
    expected = copy.deepcopy(old)
    whole = _is_old(expected)
    definitions = [expected] if whole else list(_inline(expected))
    if not definitions:
        return migrated
    try:
        for definition in definitions:
            _iso_fields(definition["fields"])
            definition["type_system"] = types.ISO
    except (KeyError, TypeError, AttributeError, ValueError) as error:
        migrated.manual.append(f"column types not converted to ISO SQL: {error}")
        return migrated
    lines = migrated.new.splitlines(keepends=True)
    new = "".join(_rewrite_block(lines) if whole else _rewrite_inline(lines))
    if _load(new) != expected:
        migrated.manual.append(
            "column types not converted to ISO SQL: write the table definition with "
            f"type_system: {types.ISO} by hand"
        )
        return migrated
    migrated.new = new
    migrated.changes.append(CHANGE)
    return migrated


def python_definitions(path: Path, text: str) -> list[str]:
    """The steps left by hand in a Python file with table definitions."""
    if "raw_table_definition" not in text or "type_system" in text:
        return []
    lines = [
        number
        for number, line in enumerate(text.splitlines(), start=1)
        if re.search(r"""["']data_type["']""", line)
    ]
    if not lines:
        return []
    return [
        f"line {lines[0]}: column types of a table definition in Python: add "
        f'"type_system": "{types.ISO}" and use ISO SQL types (docs/contract.md)'
    ]
