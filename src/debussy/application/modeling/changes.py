"""The changes of a model: each one gives another ``Draft``, with what depends on it.

A table that changes its name changes it where others name it, and one that goes out takes
with it what has no meaning without it.
"""

import re
from collections.abc import Iterable, Mapping

from debussy.application.errors import ApplicationError
from debussy.application.modeling.diagram import Role
from debussy.application.modeling.draft import Draft, with_definitions
from debussy.application.new.dimensional_model import links_to
from debussy.pipeline.data_transformation.modeling.vault import DataVault

#: Role -> the section of the YAML that declares it. A hub is in ``sources``.
SECTIONS = {
    Role.LINK: "links",
    Role.SATELLITE: "satellites",
    Role.REFERENCE: "reference_tables",
    Role.DIMENSION: "dimensions",
    Role.FACT: "facts",
}
#: How the name of a table begins, by its role.
PREFIXES = {
    Role.HUB: "hub_",
    Role.LINK: "link_",
    Role.SATELLITE: "sat_",
    Role.REFERENCE: "ref_",
    Role.DIMENSION: "dim_",
    Role.FACT: "fact_",
}
_LEAST_KEYS = 2

Sections = dict[str, dict[str, dict]]


def set_item(
    draft: Draft, section: str, name: str, item: Mapping, old: str = ""
) -> Draft:
    """Write ``item`` with the name ``name``, in the place of ``old`` when it has one.

    A value that is empty goes out of the item. None is a value: a null.
    """
    _check_name(draft.section(section), name, old)
    item = {key: value for key, value in item.items() if value not in ("", [], {})}
    found = _sections(draft)
    found[section] = _with(found.get(section, {}), old or name, name, item)
    if old and old != name:
        _rename(draft, found, section, old, name)
    more = {}
    if section == "sources":
        more = with_definitions(draft, name if draft.is_vault else item["table"])
    return draft.changed(_differ(draft, found) | more)


def set_hub(
    draft: Draft, name: str, columns: Mapping[str, str], old: str = ""
) -> Draft:
    """Write the business key ``name``, with its column in each source that has it."""
    hubs = {
        key: None
        for source in draft.section("sources").values()
        for key in _keys(source)
    }
    _check_name(hubs, name, old)
    found = _sections(draft)
    for table, source in found["sources"].items():
        keys = _keys(source)
        if table in columns:
            keys = _with(keys, old or name, name, columns[table])
        else:
            keys.pop(old or name, None)
        source.pop("keys", None)
        if keys:
            found["sources"][table] = {"keys": keys, **source}
    if old and old != name:
        _rename_hub(found, old, name)
    return draft.changed(_differ(draft, found))


def remove(draft: Draft, role: Role | None, name: str) -> tuple[Draft, list[str]]:
    """Take out a table, or a source when ``role`` is None.

    Returns the draft, and the other tables that went out with it.
    """
    found = _sections(draft)
    gone: list[str] = []
    if role is Role.HUB:
        for source in found["sources"].values():
            keys = _keys(source)
            keys.pop(name, None)
            source["keys"] = keys
            if not keys:
                del source["keys"]
        _without_key(found, name, gone)
    elif role is None:
        del found["sources"][name]
        for of in SECTIONS.values():
            _drop(found, of, lambda item: item.get("from") == name, gone)
        for source in found["sources"].values():
            _without_references(source, name)
    else:
        del found[SECTIONS[role]][name]
    _clean(draft, found, gone)
    return draft.changed(_differ(draft, found)), gone


def relate(draft: Draft, start: str, end: str) -> tuple[Draft, str]:
    """Relate two tables of the diagram, as a line from ``start`` to ``end`` says.

    Returns the draft, and the table that has the relation.
    """
    roles = {table.name: table.role for table in draft.diagram.tables}
    ends = [(roles[name], name.partition("_")[2]) for name in (start, end)]
    match ends:
        case [(Role.HUB, one), (Role.HUB, other)]:
            return _new_link(draft, one, other)
        case [(Role.LINK, link), (Role.HUB, key)] | [
            (Role.HUB, key),
            (Role.LINK, link),
        ]:
            item = draft.section("links")[link]
            if key in item["keys"]:
                raise ApplicationError(f"The link {link} has the key {key} already")
            source = item["from"]
            if key not in _keys(draft.section("sources")[source]):
                raise ApplicationError(
                    f"{source}, which the link {link} is from, has no key {key}: choose "
                    f"hub_{key} to say which column of it has the key"
                )
            item = {**item, "keys": [*item["keys"], key]}
            return set_item(draft, "links", link, item, link), f"link_{link}"
        case [(Role.FACT, fact), (Role.DIMENSION, dimension)] | [
            (Role.DIMENSION, dimension),
            (Role.FACT, fact),
        ]:
            return _new_dimension(draft, fact, dimension), f"fact_{fact}"
        case [(Role.SATELLITE | Role.REFERENCE, name), (Role.REFERENCE, code)]:
            return _new_reference(draft, roles[start], name, code), start
    raise ApplicationError(
        "A line goes between two hubs, a link and a hub, or a satellite and a reference "
        "table"
        if draft.is_vault
        else "A line goes between a fact and a dimension"
    )


def _new_link(draft: Draft, one: str, other: str) -> tuple[Draft, str]:
    both = [
        table
        for table, source in draft.section("sources").items()
        if {one, other} <= set(_keys(source))
    ]
    if not both:
        raise ApplicationError(
            f"No source has the keys {one} and {other}, so nothing says how they relate: "
            f"choose hub_{other} to say which column of a source of {one} has the key"
        )
    links = draft.section("links").items()
    related = {i["from"]: name for name, i in links if set(i["keys"]) == {one, other}}
    source = next((table for table in both if table not in related), None)
    if source is None:
        raise ApplicationError(
            f"The link {related[both[0]]} relates {one} and {other} already"
        )
    name = free_name(draft, "links", f"{one}_{other}")
    item = {"from": source, "keys": [one, other], "driving": [one]}
    return set_item(draft, "links", name, item), f"link_{name}"


def _new_dimension(draft: Draft, fact: str, dimension: str) -> Draft:
    item = draft.section("facts")[fact]
    found = item.get("dimensions") or []
    if dimension in found:
        raise ApplicationError(f"The fact {fact} has the dimension {dimension} already")
    item = {**item, "dimensions": [*found, dimension]}
    if draft.over_vault and draft.vault:
        key = draft.section("dimensions")[dimension]["key"]
        through = item.get("through") or []
        start = str(item["key"])
        links, _ = links_to(draft.vault, start, [key])
        item["through"] = ordered_links(draft.vault, start, [*through, *links])
    return set_item(draft, "facts", fact, item, fact)


def _new_reference(draft: Draft, role: Role, name: str, code: str) -> Draft:
    """The column with the name of the key of the reference table, when there is one."""
    section = SECTIONS[role]
    item = draft.section(section)[name]
    key = draft.section("reference_tables")[code]["key"]
    if key not in item["columns"]:
        raise ApplicationError(
            f"{PREFIXES[role]}{name} has no column {key}: choose it, and say which of its "
            f"columns names a row of ref_{code}"
        )
    references = {**(item.get("references") or {}), key: code}
    return set_item(draft, section, name, {**item, "references": references}, name)


def ordered_links(model: DataVault, start: str, names: Iterable[str]) -> list[str]:
    """``names`` in an order to follow them from the key ``start``.

    The ones that nothing leads to are at the end.
    """
    waiting = list(dict.fromkeys(names))
    reached = {start}
    found: list[str] = []
    while ready := [n for n in waiting if set(model.links[n].driving) <= reached]:
        found.append(ready[0])
        waiting.remove(ready[0])
        reached |= set(model.links[ready[0]].keys)
    return [*found, *waiting]


def free_name(draft: Draft, section: str, wanted: str) -> str:
    """``wanted``, with a number when another item has the name."""
    taken, name, number = draft.section(section), wanted, 2
    while name in taken:
        name, number = f"{wanted}_{number}", number + 1
    return name


def _sections(draft: Draft) -> Sections:
    """A copy of the sections, whose items can change."""
    return {
        key: {name: dict(item) for name, item in draft.section(key).items()}
        for key in ("sources", *SECTIONS.values())
        if key in draft.values
    }


def _differ(draft: Draft, found: Sections) -> dict[str, object]:
    return {key: value for key, value in found.items() if value != draft.section(key)}


def _with(items: Mapping, old: str, new: str, value) -> dict:
    """``items`` with ``new`` in the place of ``old``, or at the end."""
    changed = {
        new if key == old else key: value if key == old else item
        for key, item in items.items()
    }
    return changed if old in items else {**changed, new: value}


def _check_name(taken: Mapping, name: str, old: str) -> None:
    if not name:
        raise ApplicationError("Give it a name")
    if name != old and name in taken:
        raise ApplicationError(f"There is another {name}")


def _keys(source: Mapping) -> dict[str, str]:
    return dict(source.get("keys") or {})


# -- another name ---------------------------------------------------------
def _renamed(names: list[str], old: str, new: str) -> list[str]:
    return [new if name == old else name for name in names]


def _rename(draft: Draft, found: Sections, section: str, old: str, new: str) -> None:
    """Change the name ``old`` of an item where the others have it."""
    items = [item for of in found.values() for item in of.values()]
    if section in ("reference_tables", "sources"):
        for item in items:
            if references := item.get("references"):
                item["references"] = {
                    column: new if table == old else table
                    for column, table in references.items()
                }
    if section == "links":
        for item in items:
            if item.get("link") == old:
                item["link"] = new
    elif section == "dimensions":
        for fact in found.get("facts", {}).values():
            if "dimensions" in fact:
                fact["dimensions"] = _renamed(fact["dimensions"], old, new)
    elif section == "sources" and not draft.is_vault:
        for of in ("dimensions", "facts"):
            for item in found.get(of, {}).values():
                _rename_source(item, old, new)


def _rename_source(item: dict, old: str, new: str) -> None:
    """Change the name of a table in an item of a star, in its expressions too."""
    name = re.compile(rf"(?<![\w.\"'`$]){re.escape(old)}(?=\s*\.)")

    def change(value):
        if isinstance(value, str):
            return name.sub(new, value)
        if isinstance(value, list):
            return [change(part) for part in value]
        return {key: change(part) for key, part in value.items()}

    if item.get("from") == old:
        item["from"] = new
    for key in ("columns", "where"):
        if item.get(key):
            item[key] = change(item[key])


def _rename_hub(found: Sections, old: str, new: str) -> None:
    for link in found.get("links", {}).values():
        for part in ("keys", "driving"):
            if part in link:
                link[part] = _renamed(link[part], old, new)
    for satellite in found.get("satellites", {}).values():
        if satellite.get("key") == old:
            satellite["key"] = new


# -- what goes out --------------------------------------------------------
def _without_key(found: Sections, key: str, gone: list[str]) -> None:
    """Take the business key out of the links, and the ones left with only one key."""
    for link in found.get("links", {}).values():
        for part in ("keys", "driving"):
            if part in link:
                link[part] = [name for name in link[part] if name != key]
        if not link.get("driving"):
            link.pop("driving", None)
    _drop(found, "satellites", lambda item: item.get("key") == key, gone)
    _drop(found, "links", lambda item: len(item["keys"]) < _LEAST_KEYS, gone)


def _clean(draft: Draft, found: Sections, gone: list[str]) -> None:
    """Take out what names a table that is not there anymore."""
    links = found.get("links", {})
    _drop(
        found,
        "satellites",
        lambda item: bool(item.get("link")) and item["link"] not in links,
        gone,
    )
    if draft.is_vault:
        codes = found.get("reference_tables", {})
        for section in ("satellites", "reference_tables"):
            for item in found.get(section, {}).values():
                for table in set((item.get("references") or {}).values()) - set(codes):
                    _without_references(item, table)
    dimensions = found.get("dimensions", {})
    for fact in found.get("facts", {}).values():
        if "dimensions" in fact:
            fact["dimensions"] = [d for d in fact["dimensions"] if d in dimensions]


def _drop(found: Sections, section: str, is_gone, gone: list[str]) -> None:
    role = next((role for role, name in SECTIONS.items() if name == section))
    for name, item in list(found.get(section, {}).items()):
        if is_gone(item):
            del found[section][name]
            gone.append(f"{PREFIXES[role]}{name}")


def _without_references(item: dict, table: str) -> None:
    left = {
        column: of
        for column, of in (item.get("references") or {}).items()
        if of != table
    }
    item.pop("references", None)
    if left:
        item["references"] = left
