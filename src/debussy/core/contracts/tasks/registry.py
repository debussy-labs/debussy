"""Orchestrator implementations of named actions."""

from collections.abc import Callable
from typing import Generic, TypeVar

from debussy.core.contracts.tasks.spec import TaskSpec

Implementation = TypeVar("Implementation")


class UnknownActionError(LookupError):
    """No implementation is registered for an action name."""

    def __init__(self, orchestrator: str, action: str) -> None:
        self.orchestrator = orchestrator
        self.action = action
        super().__init__(
            f"The {orchestrator} orchestrator has no action named {action!r}"
        )


class ActionRegistry(Generic[Implementation]):
    """Maps action names to one orchestrator's implementations.

    Each orchestrator keeps its own registry, and decides what an implementation
    is: the Airflow orchestrator registers operator factories, a local executor
    registers Python callables.
    """

    def __init__(self, orchestrator: str) -> None:
        self.orchestrator = orchestrator
        self._actions: dict[str, Implementation] = {}

    def register(
        self,
        name: str,
        implementation: Implementation | None = None,
        *,
        replace: bool = False,
    ):
        """Register ``implementation`` under ``name``.

        Without ``implementation``, return a decorator that registers the
        decorated object. Registering a name twice raises ``ValueError``
        unless ``replace`` is true.
        """
        if not isinstance(name, str) or not name:
            raise ValueError("An action name must be a non-empty string")

        def decorator(target: Implementation) -> Implementation:
            if name in self._actions and not replace:
                raise ValueError(
                    f"The {self.orchestrator} orchestrator already has an action named {name!r}"
                )
            self._actions[name] = target
            return target

        if implementation is None:
            return decorator
        return decorator(implementation)

    def resolve(self, name: str) -> Implementation:
        try:
            return self._actions[name]
        except KeyError:
            raise UnknownActionError(self.orchestrator, name) from None

    def resolve_spec(self, spec: TaskSpec) -> "Implementation | Callable":
        """The implementation of a named action, or the spec's own callable."""
        if spec.is_named_action:
            return self.resolve(spec.action)
        return spec.action

    def names(self) -> frozenset:
        return frozenset(self._actions)

    def __contains__(self, name: object) -> bool:
        return name in self._actions

    def __len__(self) -> int:
        return len(self._actions)


# Small callables motifs use as task actions.
def identity(value):
    """Return ``value``.

    This makes a rendered template a task result that later tasks can read with
    ``result_of``.
    """
    return value


def short_id_task(name: str) -> TaskSpec:
    """A task whose result is a short id unique to the task instance.

    It names resources a run creates (a Spark job, a staging table).
    """
    return TaskSpec(
        name=name,
        action=identity,
        params={"value": "{{ ti.id.hex[:8] }}"},
        templated={"value"},
    )
