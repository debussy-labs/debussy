"""Changes the values of a YAML text, and keeps the rest of it.

The comments, the order and the layout of what does not change stay as they are, which a
parser and a writer of YAML would lose.
"""

from collections.abc import Mapping

import yaml

from debussy.application.errors import ApplicationError

#: A longer line is written as a block, with a line for each key.
_LONGEST = 88


def change_yaml(text: str, changes: Mapping[str, object]) -> str:
    """``text`` with other values for some of its top-level keys.

    Only what differs is written. A key with None goes out of the text.
    """
    before = yaml.safe_load(text)
    after = {
        key: value
        for key, value in {**before, **changes}.items()
        if value is not None or key not in changes
    }
    edits = _Edits(text)
    root = yaml.compose(text, yaml.SafeLoader)
    edits.mapping(root, before, after)
    changed = edits.text()
    try:
        is_right = yaml.safe_load(changed) == after
    except yaml.YAMLError:
        is_right = False
    if not is_right:
        raise ApplicationError("This change does not fit in the file: edit it by hand")
    return changed


def in_a_line(value: object) -> str:
    """``value`` as YAML in one line, which also fits inside of a list."""
    text = yaml.safe_dump(
        [value],
        default_flow_style=True,
        sort_keys=False,
        allow_unicode=True,
        width=float("inf"),
    )
    return text.strip()[1:-1]


class _Edits:
    """The parts of a text to replace, found in the nodes of its YAML."""

    def __init__(self, text: str) -> None:
        self._text = text
        self._line_end = "\r\n" if "\r\n" in text else "\n"
        self._parts: list[tuple[int, int, str]] = []

    def text(self) -> str:
        text = self._text
        # From the end, so that the places before stay the same. At one place, what was
        # asked last goes in first, to end up last.
        for start, end, new in sorted(self._parts, key=lambda part: part[:2])[::-1]:
            text = text[:start] + new + text[end:]
        return text

    def mapping(self, node: yaml.MappingNode, before: dict, after: dict) -> None:
        """Change the keys and the values of ``node`` from ``before`` to ``after``."""
        pairs = {
            yaml.safe_load(self._text[self._span(key)]): (key, value)
            for key, value in node.value
        }
        renamed = _renamed(before, after)
        if node.flow_style:
            if list(after) != list(before):
                self._replace(node, after)
                return
        else:
            self._keys(pairs, node, before, after, renamed)
        for name, value in after.items():
            old = renamed.get(name, name)
            if old in before and before[old] != value:
                self._value(*pairs[old], before[old], value)

    def _keys(self, pairs, node, before, after, renamed) -> None:
        """Rename, take out and add the keys of a block."""
        for new, old in renamed.items():
            self._parts.append((*self._bounds(pairs[old][0]), in_a_line(new)))
        for name in before:
            if name not in after and name not in renamed.values():
                key, value = pairs[name]
                start = self._text.rfind("\n", 0, key.start_mark.index) + 1
                self._parts.append((start, self._next_line(self._end(key, value)), ""))
        added = [name for name in after if name not in before and name not in renamed]
        if not added:
            return
        last = self._next_line(self._end(*node.value[-1]))
        indent = " " * node.start_mark.column
        lines = "".join(self._item(indent, name, after[name]) for name in added)
        if last and self._text[last - 1] != "\n":
            lines = self._line_end + lines
        self._parts.append((last, last, lines))

    def _value(self, key, node, before, after) -> None:
        if isinstance(before, dict) and isinstance(after, dict) and before and after:
            self.mapping(node, before, after)
            return
        if isinstance(after, dict) and after and not before:
            # The first item of a section begins a block under its key.
            indent = " " * (key.start_mark.column + 2)
            lines = "".join(self._item(indent, *item) for item in after.items())
            start = self._text.index(":", key.end_mark.index) + 1
            end = max(start, self._end(key, node))
            self._parts.append(
                (start, end, self._line_end + lines.removesuffix(self._line_end))
            )
            return
        self._replace(node, after, key)

    def _replace(self, node: yaml.Node, value, key: yaml.Node | None = None) -> None:
        """Write ``value`` in one line in the place of ``node``."""
        start, end = self._bounds(node)
        new = in_a_line(value)
        if key is not None and (start == end or _is_block(node)):
            start = self._text.index(":", key.end_mark.index) + 1
            end = max(start, end)
            new = f" {new}"
        self._parts.append((start, end, new))

    def _item(self, indent: str, name: str, value) -> str:
        """A key and its value, in one line or, when it is long, in some."""
        key = in_a_line(name)
        line = f"{indent}{key}: {in_a_line(value)}"
        if len(line) > _LONGEST and isinstance(value, dict):
            parts = [
                f"{indent}  {in_a_line(k)}: {in_a_line(v)}" for k, v in value.items()
            ]
            line = self._line_end.join([f"{indent}{key}:", *parts])
        return line + self._line_end

    # -- places ------------------------------------------------------------
    def _bounds(self, node: yaml.Node) -> tuple[int, int]:
        """Where ``node`` starts and ends, without what follows a block."""
        start, end = node.start_mark.index, node.end_mark.index
        if _is_block(node):
            last = node.value[-1]
            end = self._end(*(last if isinstance(last, tuple) else (last, last)))
        return start, end

    def _span(self, node: yaml.Node) -> slice:
        return slice(*self._bounds(node))

    def _end(self, key: yaml.Node, value: yaml.Node) -> int:
        """Where the value of ``key`` ends, or the ``:`` when it has none."""
        start, end = self._bounds(value)
        if start == end and value is not key:
            return self._text.index(":", key.end_mark.index) + 1
        return len(self._text[:end].rstrip())

    def _next_line(self, place: int) -> int:
        end = self._text.find("\n", place)
        return len(self._text) if end < 0 else end + 1


def _is_block(node: yaml.Node) -> bool:
    is_collection = isinstance(node, yaml.CollectionNode)
    return is_collection and not node.flow_style and bool(node.value)


def _renamed(before: dict, after: dict) -> dict:
    """The new name of each key that changed its name, and not its place -> the old one."""
    if len(before) != len(after):
        return {}
    pairs = zip(before, after, strict=True)
    return {
        new: old
        for old, new in pairs
        if old != new and old not in after and new not in before
    }
