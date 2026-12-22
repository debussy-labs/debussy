"""``debussy plan --format tree|mermaid|dot``: the plan drawn as a graph.

Movements, phrases and motifs nest as groups; tasks are numbered in run order, as in
the text format. ``tree`` draws the groups in the terminal; ``mermaid`` and ``dot``
write a graph that GitHub, VS Code or Graphviz (``dot -Tsvg``) draw.
"""

from dataclasses import dataclass, field

from debussy.orchestrator.local import Plan


@dataclass
class _Node:
    """A group or a task of the plan, with its children in run order."""

    label: str
    kind: str
    number: int = 0
    action: str = ""
    children: list["_Node"] = field(default_factory=list)

    @property
    def first(self) -> int:
        """The run-order number of the first task in this node."""
        if self.kind == "task":
            return self.number
        return min((child.first for child in self.children), default=0)


def _short(node_id: str, parent_id: str | None) -> str:
    if parent_id and node_id.startswith(parent_id + "."):
        return node_id[len(parent_id) + 1 :]
    return node_id


def _build(data: dict) -> tuple[_Node, dict[str, int], list[dict]]:
    """The plan as a tree of nodes, the task numbers and the tasks in run order."""
    tasks = data["tasks"]
    numbers = {task["id"]: index for index, task in enumerate(tasks, start=1)}
    groups = data["groups"]
    root = _Node(data["dag_id"], "pipeline")
    nodes: dict[str | None, _Node] = {None: root}

    def group_node(group_id: str | None) -> _Node:
        if group_id is None or group_id in nodes:
            return nodes[group_id]
        parent_id = groups[group_id]["parent"]
        node = _Node(_short(group_id, parent_id), groups[group_id]["kind"])
        group_node(parent_id).children.append(node)
        nodes[group_id] = node
        return node

    for task in tasks:
        parent = group_node(task["group"])
        parent.children.append(
            _Node(
                _short(task["id"], task["group"]),
                "task",
                numbers[task["id"]],
                task["action"],
            )
        )
    for node in nodes.values():
        node.children.sort(key=lambda child: child.first)
    return root, numbers, tasks


def _edges(tasks: list[dict], numbers: dict[str, int]) -> list[tuple[int, int]]:
    """Every (upstream, downstream) pair of task numbers, in run order."""
    return sorted(
        (numbers[up], numbers[task["id"]]) for task in tasks for up in task["upstream"]
    )


def _after(task: dict, numbers: dict[str, int], previous: int) -> list[int]:
    """The upstream task numbers worth showing: all but a lone previous line."""
    ups = sorted(numbers[up] for up in task["upstream"])
    if ups == [previous]:
        return []
    return ups


def render_tree(data: dict) -> str:
    """The plan as an indented tree of groups and numbered tasks."""
    root, numbers, tasks = _build(data)
    by_number = {numbers[task["id"]]: task for task in tasks}
    width = len(str(len(tasks)))
    lines = [f"Pipeline {root.label}: {len(tasks)} tasks"]
    previous = 0

    def walk(node: _Node, prefix: str) -> None:
        nonlocal previous
        for index, child in enumerate(node.children):
            last = index == len(node.children) - 1
            branch = "└── " if last else "├── "
            if child.kind == "task":
                task = by_number[child.number]
                line = f"{child.number:>{width}}. {child.label}  [{child.action}]"
                notes = []
                after = _after(task, numbers, previous)
                previous = child.number
                if after:
                    notes.append("after " + ", ".join(map(str, after)))
                if task["always_run"]:
                    notes.append("always runs")
                if notes:
                    line += f"  ({'; '.join(notes)})"
                lines.append(prefix + branch + line)
            else:
                lines.append(f"{prefix}{branch}{child.label} ({child.kind})")
                walk(child, prefix + ("    " if last else "│   "))

    walk(root, "")
    return "\n".join(lines)


def _mermaid_text(text: str) -> str:
    return text.replace('"', "#quot;")


def render_mermaid(data: dict) -> str:
    """The plan as a Mermaid flowchart, left to right like the DOT graph.

    Groups are subgraphs, tasks are rounded nodes.
    """
    root, numbers, tasks = _build(data)
    lines = [
        # Mermaid wraps labels at 200 pixels by default, splitting the task names.
        "---",
        "config:",
        "  flowchart:",
        "    wrappingWidth: 600",
        "---",
        "flowchart LR",
        f"  %% Pipeline {root.label}: {len(tasks)} tasks",
    ]
    counter = iter(range(1, 1_000_000))

    def walk(node: _Node, indent: str) -> None:
        for child in node.children:
            if child.kind == "task":
                label = _mermaid_text(f"{child.number}. {child.label}")
                action = _mermaid_text(child.action)
                lines.append(f'{indent}t{child.number}("{label}<br/>{action}")')
            else:
                label = _mermaid_text(f"{child.label} ({child.kind})")
                lines.append(f'{indent}subgraph g{next(counter)}["{label}"]')
                # Without it, Mermaid turns each nested level sideways.
                lines.append(f"{indent}  direction LR")
                walk(child, indent + "  ")
                lines.append(f"{indent}end")

    walk(root, "  ")
    lines.extend(f"  t{up} --> t{down}" for up, down in _edges(tasks, numbers))
    return "\n".join(lines)


def _dot_text(text: str) -> str:
    return text.replace("\\", "\\\\").replace('"', '\\"')


def render_dot(data: dict) -> str:
    """The plan as a Graphviz digraph: groups are clusters, tasks are boxes."""
    root, numbers, tasks = _build(data)
    lines = [
        f'digraph "{_dot_text(root.label)}" {{',
        "  rankdir=LR;",
        '  node [shape=box, style=rounded, fontname="Helvetica"];',
        '  graph [fontname="Helvetica"];',
    ]
    counter = iter(range(1, 1_000_000))

    def walk(node: _Node, indent: str) -> None:
        for child in node.children:
            if child.kind == "task":
                label = (
                    _dot_text(f"{child.number}. {child.label}")
                    + "\\n"
                    + _dot_text(child.action)
                )
                lines.append(f'{indent}t{child.number} [label="{label}"];')
            else:
                lines.append(f"{indent}subgraph cluster_{next(counter)} {{")
                lines.append(
                    f'{indent}  label="{_dot_text(f"{child.label} ({child.kind})")}";'
                )
                walk(child, indent + "  ")
                lines.append(f"{indent}}}")

    walk(root, "  ")
    lines.extend(f"  t{up} -> t{down};" for up, down in _edges(tasks, numbers))
    lines.append("}")
    return "\n".join(lines)


RENDERERS = {"tree": render_tree, "mermaid": render_mermaid, "dot": render_dot}


def render_graph(plan: Plan, fmt: str) -> str:
    """The plan in one of the ``RENDERERS`` formats."""
    return RENDERERS[fmt](plan.to_dict())
