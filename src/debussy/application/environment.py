"""The environment file: find it, write a new one, and check what it names."""

import os
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path

import yaml

from debussy.application.errors import (
    ApplicationError,
    EnvironmentNotFound,
    FileInTheWay,
)
from debussy.core.config.environment import ConfigEnvironment, scaffold
from debussy.core.local import (
    ENVIRONMENT_FILE_NAMES,
    ENVIRONMENT_FILE_VARIABLE,
    nearest_environment_file,
)
from debussy.routing import resources
from debussy.routing.resources import Resource


def find_environment_file(pipeline_file: Path) -> Path | None:
    """The nearest ``environment.yaml`` in the pipeline's folder or a parent.

    It stops at the current directory when the pipeline is under it.
    """
    cwd = Path.cwd().resolve()
    folder = pipeline_file.resolve().parent
    for candidate_dir in (folder, *folder.parents):
        for name in ENVIRONMENT_FILE_NAMES:
            candidate = candidate_dir / name
            if candidate.is_file():
                return candidate
        if candidate_dir == cwd:
            break
    return None


def environment_file_given(explicit: str | None) -> Path | None:
    """The file the user named, else ``$DEBUSSY_ENVIRONMENT_FILE``, else ``None``."""
    value = explicit or os.environ.get(ENVIRONMENT_FILE_VARIABLE)
    return Path(value).expanduser() if value else None


def pipeline_environment_file(path: Path, explicit: str | None) -> Path:
    """The environment file of the pipeline file ``path``."""
    if not path.is_file():
        raise ApplicationError(f"No such file: {path}")
    found = (
        environment_file_given(explicit)
        or find_environment_file(path)
        or nearest_environment_file(Path.cwd())  # the project's, from a folder in it
    )
    if found is None:
        raise EnvironmentNotFound(
            f"No environment.yaml found next to {path} or in its parent folders"
        )
    return found


def project_environment_file(explicit: str | None) -> Path:
    """The environment file of the project the current directory is in."""
    path = environment_file_given(explicit) or nearest_environment_file(Path.cwd())
    if path is None:
        raise EnvironmentNotFound("No environment.yaml in this folder or its parents")
    return path.resolve()


def new_environment(
    given: scaffold.Answers,
    ask: Callable[[scaffold.Question, str], str],
    extra: tuple[str, ...] = (),
) -> dict:
    """The environment of the answers to the questions about a new one.

    ``ask`` gets a question and its default, and returns the answer. The ``given`` answers
    are not asked. ``extra`` are the keys of the caller's own questions, for the message
    about an unknown one.
    """
    keys = [*dict.fromkeys(q.key for q in scaffold.questions()), *extra]
    unknown = sorted(set(given) - set(keys))
    if unknown:
        raise ApplicationError(
            f"There is no question {', '.join(unknown)}: the keys are {', '.join(keys)}"
        )
    environment = scaffold.build_environment(scaffold.ask_all(ask, given))
    # Write only an environment that loads.
    ConfigEnvironment.load_from_dict(environment, source="The environment")
    return environment


def check_can_write(path: Path, overwrite: bool = False) -> None:
    """Refuse a file that exists, unless it is to be overwritten."""
    if path.exists() and not overwrite:
        raise FileInTheWay(f"{path} exists")


def write_environment(path: Path, environment: dict) -> None:
    """Write ``environment`` to ``path``, and load it to be sure of it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(scaffold.render_environment(environment), encoding="utf-8")
    ConfigEnvironment.load_from_file(str(path))


def uses_cloud(path: Path) -> bool:
    """Whether the environment file ``path`` has a platform: a cloud with the buckets.

    Every warehouse but the one of this machine needs one. A file that cannot be read
    counts as one that has it.
    """
    try:
        values = yaml.safe_load(_read(path))
        environment = ConfigEnvironment.load_from_dict(values, source=str(path))
    except (OSError, ValueError, yaml.YAMLError):
        return True
    return environment.platform is not None


#: Where a value is in the file: the keys that lead to it, and the positions in a list.
SettingPath = tuple[str | int, ...]
_STRING = "tag:yaml.org,2002:str"


@dataclass(frozen=True)
class Setting:
    """A value of an environment file."""

    path: SettingPath
    value: str
    #: What ``debussy init`` asks about it, when it does.
    about: str = ""


@dataclass(frozen=True)
class _Value:
    """A value in the text of the file, from ``start`` to ``end``."""

    value: str
    start: int
    end: int
    is_text: bool


def _values(
    node: yaml.Node | None, path: SettingPath = ()
) -> Iterator[tuple[SettingPath, _Value]]:
    """The values under ``node`` that are on one line, and where each one is."""
    if isinstance(node, yaml.MappingNode):
        for key, value in node.value:
            yield from _values(value, (*path, str(key.value)))
    elif isinstance(node, yaml.SequenceNode):
        for position, value in enumerate(node.value):
            yield from _values(value, (*path, position))
    elif isinstance(node, yaml.ScalarNode):
        start, end = node.start_mark, node.end_mark
        if start and end and start.line == end.line and start.index < end.index:
            is_text = node.tag == _STRING
            yield path, _Value(node.value, start.index, end.index, is_text)


def _questions(platform: str) -> dict[SettingPath, str]:
    """Where the answer to a question goes, for the ones whose key says it."""
    providers, engines = scaffold.provider_scaffolds(), scaffold.engine_scaffolds()
    asked = {("name",): "Tells this environment from the others, such as dev."}
    asked["warehouse", "connection_id"] = (
        "An Airflow connection, or DEBUSSY__CONNECTION__<ID> locally."
    )
    if platform in providers:
        for question in providers[platform].QUESTIONS:
            asked["platform", question.key] = question.text
    for name, engine in engines.items():
        for question in engine.QUESTIONS:
            asked["engines", name, question.key] = question.text
    return asked


def _composed(text: str) -> dict[SettingPath, _Value]:
    try:
        return dict(_values(yaml.compose(text, yaml.SafeLoader)))
    except yaml.YAMLError as error:
        raise ApplicationError(f"The environment is not valid YAML: {error}") from None


def environment_settings(path: Path) -> list[Setting]:
    """The values of the environment file ``path``, in its order."""
    found = _composed(_read(path))
    platform = found.get(("platform", "type"))
    questions = _questions(platform.value if platform else "")
    return [
        Setting(where, value.value, questions.get(where, ""))
        for where, value in found.items()
    ]


def change_environment(path: Path, changes: Mapping[SettingPath, str]) -> None:
    """Write new values in the environment file ``path``, and keep the rest of it.

    The comments, the order and the layout stay as they are. A file that would not load
    is not written.
    """
    text = _read(path)
    before = _composed(text)
    # From the end of the file, so that the places before it stay the same.
    places = sorted(changes, key=lambda where: before[where].start)
    for where in reversed(places):
        old = before[where]
        new = changes[where]
        if old.is_text:
            # In a list on one line, it gets the quotes that it may need anywhere.
            listed = yaml.safe_dump(
                [new], default_flow_style=True, allow_unicode=True, width=len(new) + 80
            )
            new = listed.strip().removeprefix("[").removesuffix("]")
        text = text[: old.start] + new + text[old.end :]
    expected = {where: old.value for where, old in before.items()} | dict(changes)
    if {where: new.value for where, new in _composed(text).items()} != expected:
        raise ApplicationError("These values do not fit in the file: edit it by hand")
    ConfigEnvironment.load_from_dict(yaml.safe_load(text), source="The environment")
    path.write_bytes(text.encode("utf-8"))


def _read(path: Path) -> str:
    """The text of ``path`` with its own line ends, which ``read_text`` changes."""
    return path.read_bytes().decode("utf-8")


@dataclass(frozen=True)
class EnvironmentCheck:
    """The buckets, schemas and files an environment names, and which exist."""

    environment: Path
    #: The environment's ``name``.
    name: str
    resources: list[Resource]

    def _in(self, state: str) -> list[Resource]:
        return [resource for resource in self.resources if resource.state == state]

    @property
    def missing(self) -> list[Resource]:
        return self._in(resources.MISSING)

    @property
    def unknown(self) -> list[Resource]:
        """The ones that could not be checked."""
        return self._in(resources.UNKNOWN)

    @property
    def ok(self) -> bool:
        return not (self.missing or self.unknown)

    def to_dict(self) -> dict:
        return {
            "ok": self.ok,
            "environment": str(self.environment),
            "name": self.name,
            "resources": [
                {
                    "state": resource.state,
                    "kind": resource.kind,
                    "name": resource.name,
                    "keys": resource.keys,
                    "error": resource.error,
                }
                for resource in self.resources
            ],
        }


def check_environment(path: Path) -> EnvironmentCheck:
    """Check what the environment file ``path`` names. It creates nothing."""
    environment = ConfigEnvironment.load_from_file(str(path))
    found = resources.environment_resources(environment)
    for resource in found:
        resource.check()
    return EnvironmentCheck(path, environment.name, found)


def create_missing(check: EnvironmentCheck) -> Iterator[tuple[Resource, str | None]]:
    """Create what is missing: each resource, and why it failed or ``None``.

    Each one is created when the iterator gets to it, and a failure does not stop the
    next ones.
    """
    for resource in check.missing:
        if resource.create is None:
            yield resource, "Debussy cannot create it, create it yourself"
            continue
        error = None
        try:
            resource.create()
        except Exception as failure:  # credentials, permissions, network
            error = f"{type(failure).__name__}: {failure}"
        yield resource, error
