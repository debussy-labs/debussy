"""The graph the local orchestrator builds: groups, tasks and their edges."""

import fnmatch
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from typing import Any, Optional

from debussy.core.contracts.tasks import TaskSpec


@dataclass(eq=False)
class Group:
    """A movement, phrase or motif group.

    Like an Airflow task group, its id is prefixed with its parent's.
    """

    id: str
    kind: str
    plan: "Plan"
    parent: Optional["Group"] = None

    @property
    def tasks(self) -> list["PlannedTask"]:
        """The tasks in this group and its subgroups, in build order."""
        return [task for task in self.plan.tasks.values() if task.belongs_to(self)]

    def roots(self) -> list["PlannedTask"]:
        """Tasks with no upstream task inside the group."""
        members = {task.id for task in self.tasks}
        return [task for task in self.tasks if not task.upstream & members]

    def leaves(self) -> list["PlannedTask"]:
        """Tasks with no downstream task inside the group."""
        tasks = self.tasks
        members = {task.id for task in tasks}
        has_downstream = {up for task in tasks for up in task.upstream & members}
        return [task for task in tasks if task.id not in has_downstream]


@dataclass(eq=False)
class PlannedTask:
    """One task: its spec, its group and the ids of its upstream tasks."""

    id: str
    spec: TaskSpec
    group: Group | None
    #: The motif's tasks by spec name -> task id, so ``task_result('name')``
    #: and ``result_of`` resolve within the motif.
    motif_tasks: dict[str, str] = field(default_factory=dict)
    upstream: set = field(default_factory=set)

    def belongs_to(self, group: Group) -> bool:
        parent = self.group
        while parent is not None:
            if parent is group:
                return True
            parent = parent.parent
        return False

    def roots(self) -> list["PlannedTask"]:
        return [self]

    def leaves(self) -> list["PlannedTask"]:
        return [self]


Node = Group | PlannedTask


@dataclass(eq=False)
class Plan:
    """A pipeline as the local orchestrator runs it."""

    dag_id: str
    #: The pipeline's neutral settings (schedule, start_date, retries...) and
    #: its ``pipeline.local`` ones.
    dag_kwargs: dict[str, Any] = field(default_factory=dict)
    groups: dict[str, Group] = field(default_factory=dict)
    #: Tasks by id, in build order.
    tasks: dict[str, PlannedTask] = field(default_factory=dict)

    def add_group(self, group_id: str, kind: str, parent: Group | None) -> Group:
        full_id = f"{parent.id}.{group_id}" if parent else group_id
        if full_id in self.groups:
            raise ValueError(f"Duplicate group id {full_id!r} in {self.dag_id!r}")
        group = Group(full_id, kind, self, parent)
        self.groups[full_id] = group
        return group

    def add_task(self, spec: TaskSpec, group: Group | None) -> PlannedTask:
        task_id = f"{group.id}.{spec.name}" if group else spec.name
        if task_id in self.tasks:
            raise ValueError(f"Duplicate task id {task_id!r} in {self.dag_id!r}")
        task = PlannedTask(task_id, spec, group)
        self.tasks[task_id] = task
        return task

    def chain(self, upstream: Node, downstream: Node) -> None:
        """Run ``downstream`` after ``upstream``.

        Every leaf of the first goes before every root of the second, as Airflow chains
        task groups.
        """
        roots = downstream.roots()
        for leaf in upstream.leaves():
            for root in roots:
                if root is leaf:
                    raise ValueError(f"Task {leaf.id!r} cannot depend on itself")
                root.upstream.add(leaf.id)

    def edges(self) -> list[tuple]:
        """Sorted (upstream id, downstream id) pairs."""
        return sorted(
            (up, task.id) for task in self.tasks.values() for up in task.upstream
        )

    def topological_order(self) -> list[PlannedTask]:
        """The tasks in an order that respects every edge.

        Among the tasks that are ready, build order wins, so the order is stable.
        """
        remaining = {
            task_id: set(task.upstream) for task_id, task in self.tasks.items()
        }
        unknown = {up for ups in remaining.values() for up in ups} - remaining.keys()
        if unknown:
            raise ValueError(f"Edges to unknown tasks: {sorted(unknown)}")
        order: list[PlannedTask] = []
        done: set = set()
        while remaining:
            ready = [task_id for task_id, ups in remaining.items() if ups <= done]
            if not ready:
                raise ValueError(f"Cycle among tasks: {sorted(remaining)}")
            for task_id in ready:
                order.append(self.tasks[task_id])
                done.add(task_id)
                del remaining[task_id]
        return order

    def select(self, patterns: Iterable[str]) -> set[str]:
        """The ids of the tasks matching any of ``patterns``.

        A pattern is a task id, or a shell-style pattern such as ``*.LoadMotif.*``. A
        pattern that matches nothing raises ``ValueError``.
        """
        selected: set[str] = set()
        for pattern in patterns:
            matches = {
                task_id
                for task_id in self.tasks
                if task_id == pattern or fnmatch.fnmatchcase(task_id, pattern)
            }
            if not matches:
                raise ValueError(f"No task of {self.dag_id!r} matches {pattern!r}")
            selected |= matches
        return selected

    def downstream_of(self, task_ids: Iterable[str]) -> set[str]:
        """``task_ids`` and every task that runs after one of them."""
        result = set(task_ids)
        for task in self.topological_order():
            if task.upstream & result:
                result.add(task.id)
        return result

    def __iter__(self) -> Iterator[PlannedTask]:
        return iter(self.topological_order())

    def to_dict(self) -> dict:
        """The plan as plain data, for ``debussy plan --json``."""
        return {
            "dag_id": self.dag_id,
            "groups": {
                group.id: {
                    "kind": group.kind,
                    "parent": group.parent.id if group.parent else None,
                }
                for group in self.groups.values()
            },
            "tasks": [
                {
                    "id": task.id,
                    "group": task.group.id if task.group else None,
                    "action": (
                        task.spec.action
                        if task.spec.is_named_action
                        else _callable_name(task.spec.action)
                    ),
                    "upstream": sorted(task.upstream),
                    "templated": sorted(task.spec.templated),
                    "retries": task.spec.retries,
                    "always_run": task.spec.always_run,
                }
                for task in self.topological_order()
            ],
        }


def _callable_name(action) -> str:
    module = getattr(action, "__module__", "") or ""
    name = getattr(action, "__qualname__", None) or type(action).__qualname__
    return f"{module}.{name}" if module else name
