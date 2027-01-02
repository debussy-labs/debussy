"""A pipeline as the boxes and the arrows of its drawing, without Qt.

Each movement is a lane, and each of its phrases a box. An arrow goes from a box to the
ones that wait for it.
"""

import re
from collections.abc import Mapping
from dataclasses import dataclass, field

#: The phrases whose names do not say what they do to who does not know Debussy.
_TITLES = {
    "StartPhrase": "Start",
    "EndPhrase": "End",
    "CreateOrUpdateRawTablePhrase": "Create the raw table",
    "IngestionSourceToRawVaultStoragePhrase": "Extract from the source",
    "RawVaultStorageLoadToDataWarehouseRawPhrase": "Load the raw table",
    "WarehouseTransformationPhrase": "Write the tables",
    "DataWarehouseToReverseEtlPhrase": "Query the warehouse",
    "DataWarehouseReverseEtlToTempToStoragePhrase": "Export to a file",
    "StorageToRdbmsDestinationPhrase": "Write to the database",
    "StorageToStorageDestinationPhrase": "Send the file",
}
_WORD = re.compile(r"[A-Z]+(?=[A-Z][a-z])|[A-Z]?[a-z]+|[A-Z]+|\d+")
#: The states of the tasks of a box that give its own, the first found.
_ORDER = (
    "failed",
    "cancelled",
    "running",
    "upstream_failed",
    "not_run",
    "skipped",
    "success",
)
WAITING = "waiting"


@dataclass
class Box:
    """A phrase, or a task that is in none."""

    id: str
    title: str
    tasks: list[str] = field(default_factory=list)
    column: int = 0

    def state(self, states: Mapping[str, str]) -> str:
        """The state of the box, from the ones of its tasks."""
        found = [states.get(task, WAITING) for task in self.tasks]
        for state in _ORDER[:-1]:
            if state in found:
                return state
        if WAITING not in found:
            return "success"
        return "running" if "success" in found else WAITING


@dataclass
class Lane:
    """A movement."""

    id: str
    title: str
    boxes: list[Box] = field(default_factory=list)


@dataclass(frozen=True)
class Flow:
    lanes: list[Lane]
    #: Pairs of ids of boxes.
    arrows: list[tuple[str, str]]


def step_title(name: str) -> str:
    """What a phrase does, in words."""
    if name in _TITLES:
        return _TITLES[name]
    return " ".join(_WORD.findall(name.removesuffix("Phrase"))).capitalize() or name


def movement_title(movement: str) -> str:
    """The name of the movement, or what it does when it has none."""
    kind, _, name = movement.partition("Movement_")
    return name or step_title(kind.removesuffix("Movement"))


def _path(group: str | None, groups: Mapping[str, dict]) -> list[str]:
    """The groups that a task is in, the widest first."""
    found = []
    while group is not None:
        found.insert(0, group)
        group = groups[group]["parent"]
    return found


def flow(plan: Mapping) -> Flow:
    """The drawing of a plan, from ``plan_to_dict``."""
    groups, tasks = plan["groups"], plan["tasks"]
    lanes: dict[str, Lane] = {}
    boxes: dict[str, Box] = {}
    box_of: dict[str, str] = {}
    for task in tasks:
        path = _path(task["group"], groups)
        movement = path[0] if path else plan["dag_id"]
        title = movement_title(movement) if path else movement
        if movement not in lanes:
            lanes[movement] = Lane(movement, title)
        box = path[1] if len(path) > 1 else task["id"]
        if box not in boxes:
            boxes[box] = Box(box, step_title(box.removeprefix(f"{movement}.")))
            lanes[movement].boxes.append(boxes[box])
        boxes[box].tasks.append(task["id"])
        box_of[task["id"]] = box
    arrows = {
        (box_of[up], box_of[task["id"]]): None
        for task in tasks
        for up in task["upstream"]
        if box_of[up] != box_of[task["id"]]
    }
    # The tasks are in the order that they run: a box comes after the ones it waits for.
    for task in tasks:
        box = boxes[box_of[task["id"]]]
        for up in task["upstream"]:
            if box_of[up] != box.id:
                box.column = max(box.column, boxes[box_of[up]].column + 1)
    return Flow(list(lanes.values()), list(arrows))
