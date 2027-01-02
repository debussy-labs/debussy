"""Where each table of a diagram goes, without Qt.

The tables go in columns, from the ones that name others to the ones that are named, and
in each column near the ones that they relate to.
"""

from collections.abc import Iterable, Mapping
from math import sqrt

from debussy.application.modeling.diagram import Diagram, DiagramTable, Role

GAP_X, GAP_Y = 90, 28
#: Between the tables of two groups.
GAP_GROUP = 80
#: How many times each column is sorted again by the places of the others.
_SWEEPS = 6

Size = tuple[float, float]
Place = tuple[float, float]


def place(diagram: Diagram, sizes: Mapping[str, Size]) -> dict[str, Place]:
    """The left top corner of each table, whose width and height are in ``sizes``.

    The tables of a group are together, and the groups go from left to right.
    """
    groups: dict[str, list[DiagramTable]] = {}
    for table in diagram.tables:
        groups.setdefault(table.group, []).append(table)
    if len(groups) < 2:
        return _place_group(diagram, sizes, 1200.0)
    places: dict[str, Place] = {}
    left = 0.0
    for tables in groups.values():
        names = {table.name for table in tables}
        inside = [r for r in diagram.relations if {r.start, r.end} <= names]
        rooms = [(sizes[n][0] + GAP_X / 2) * (sizes[n][1] + GAP_Y) for n in names]
        # As wide as it is high, when no line says where its tables go.
        found = _place_group(
            Diagram(tuple(tables), tuple(inside)), sizes, sqrt(sum(rooms))
        )
        places |= {name: (left + x, y) for name, (x, y) in found.items()}
        left = max(places[name][0] + sizes[name][0] for name in names) + GAP_GROUP
    return places


def _place_group(
    diagram: Diagram, sizes: Mapping[str, Size], width: float
) -> dict[str, Place]:
    """Place the tables, with the ones that relate to no other in rows of ``width``."""
    related = {relation.start for relation in diagram.relations}
    related |= {relation.end for relation in diagram.relations}
    columns = _columns(diagram, related)
    _sort(columns, diagram, sizes)
    places: dict[str, Place] = {}
    tallest = max((_height(column, sizes) for column in columns), default=0.0)
    left = 0.0
    for column in columns:
        top = (tallest - _height(column, sizes)) / 2
        for name in column:
            places[name] = (left, top)
            top += sizes[name][1] + GAP_Y
        left += max(sizes[name][0] for name in column) + GAP_X
    alone = [table.name for table in diagram.tables if table.name not in related]
    top = tallest + 2 * GAP_Y if columns else 0.0
    places.update(_rows(alone, sizes, top, max(left, width)))
    return places


def _columns(diagram: Diagram, related: set[str]) -> list[list[str]]:
    ranks = _ranks(diagram)
    found: dict[float, list[str]] = {}
    for table in diagram.tables:
        if table.name in related:
            found.setdefault(ranks[table.name], []).append(table.name)
    return [found[rank] for rank in sorted(found)]


def _ranks(diagram: Diagram) -> dict[str, float]:
    """The column of each table, which the kind of model decides."""
    roles = {table.name: table.role for table in diagram.tables}
    if Role.HUB in roles.values():
        # A warehouse can have both models: the star goes on the right of the vault.
        ranks = _vault_ranks(diagram, roles)
        right = max(ranks.values()) + 2
        star = _star_ranks(roles)
        return ranks | {name: right + rank for name, rank in star.items()}
    if Role.FACT in roles.values():
        return dict.fromkeys(roles, 0) | _star_ranks(roles)
    return _depths(roles, diagram)


def _star_ranks(roles: Mapping[str, Role]) -> dict[str, float]:
    """The facts in the middle, and the dimensions on both sides."""
    dimensions = [name for name, role in roles.items() if role is Role.DIMENSION]
    ranks: dict[str, float] = {
        name: (-1, 1)[at % 2] for at, name in enumerate(dimensions)
    }
    return ranks | {name: 0 for name, role in roles.items() if role is Role.FACT}


def _vault_ranks(diagram: Diagram, roles: Mapping[str, Role]) -> dict[str, float]:
    """The links, the hubs, and around them what describes each one."""
    codes = _depths((n for n, role in roles.items() if role is Role.REFERENCE), diagram)
    ranks: dict[str, float] = {}
    for name, role in roles.items():
        ends = {r.end for r in diagram.relations if r.start == name}
        if role is Role.REFERENCE:
            ranks[name] = 4 + codes[name]
        elif role is Role.SATELLITE:
            of_link = any(roles[end] is Role.LINK for end in ends)
            ranks[name] = 0 if of_link else 3
        else:
            ranks[name] = 1 if role is Role.LINK else 2
    return ranks


def _depths(names: Iterable[str], diagram: Diagram) -> dict[str, float]:
    """How many tables are before each one, in the longest way to it.

    A table that names itself, or two that name each other, are not followed again.
    """
    names = list(names)
    before: dict[str, list[str]] = {name: [] for name in names}
    for relation in diagram.relations:
        if relation.start in before and relation.end in before:
            before[relation.end].append(relation.start)
    depths: dict[str, float] = {}

    def depth(name: str, way: tuple[str, ...]) -> float:
        if name not in depths:
            found = [
                depth(other, (*way, name)) + 1
                for other in before[name]
                if other not in way and other != name
            ]
            depths[name] = max(found, default=0)
        return depths[name]

    for name in names:
        depth(name, ())
    return depths


def _height(column: Iterable[str], sizes: Mapping[str, Size]) -> float:
    return sum(sizes[name][1] + GAP_Y for name in column) - GAP_Y


def _sort(
    columns: list[list[str]], diagram: Diagram, sizes: Mapping[str, Size]
) -> None:
    """Put each table near the middle of the ones that it relates to."""
    near: dict[str, set[str]] = {name: set() for column in columns for name in column}
    for relation in diagram.relations:
        if relation.start != relation.end:
            near[relation.start].add(relation.end)
            near[relation.end].add(relation.start)
    middles: dict[str, float] = {}

    def measure(column: list[str]) -> None:
        top = -_height(column, sizes) / 2
        for name in column:
            middles[name] = top + sizes[name][1] / 2
            top += sizes[name][1] + GAP_Y

    for column in columns:
        measure(column)
    for sweep in range(_SWEEPS):
        for column in columns if sweep % 2 else reversed(columns):
            wanted = {
                name: sum(middles[other] for other in near[name]) / len(near[name])
                if near[name]
                else middles[name]
                for name in column
            }
            column.sort(key=wanted.__getitem__)
            measure(column)


def _rows(
    names: list[str], sizes: Mapping[str, Size], top: float, width: float
) -> dict[str, Place]:
    """The tables that relate to no other, in rows."""
    places = {}
    left = tallest = 0.0
    for name in names:
        if left and left + sizes[name][0] > width:
            top += tallest + GAP_Y
            left = tallest = 0.0
        places[name] = (left, top)
        left += sizes[name][0] + GAP_X / 2
        tallest = max(tallest, sizes[name][1])
    return places
