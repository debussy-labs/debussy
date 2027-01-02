"""A new ``dbt_transformation``, from the folder of a dbt project."""

import os
from dataclasses import dataclass
from pathlib import Path

import yaml

from debussy.application.errors import ApplicationError
from debussy.application.new.pipeline import (
    PIPELINE_FILE,
    Request,
    check_names,
    check_options,
    identifier,
)
from debussy.application.schema.definition import yaml_scalar

PROJECT_FILE = "dbt_project.yml"
PROFILES_FILE = "profiles.yml"
_OPTIONS = ("dbt_project", "profiles_dir", "target", "select")


@dataclass(frozen=True)
class Movement:
    name: str
    project: Path
    #: ``None`` leaves dbt to find it.
    profiles: Path | None
    target: str | None
    select: str | None


def write(request: Request) -> dict[str, str]:
    """The files of the pipeline."""
    defaults = request.given.movement_defaults
    for options in (defaults, *request.given.movements):
        check_options(request.type, options, _OPTIONS)
    # Without a movement there is one, with the name of its dbt project.
    movements = [
        _movement(request, {**defaults, **options})
        for options in request.given.movements or ({},)
    ]
    check_names([movement.name for movement in movements])
    if any(movement.profiles is None for movement in movements):
        request.dialog.tell(
            f"The project has no {PROFILES_FILE}: dbt reads the one of its own folder, "
            "~/.dbt, on the machine that runs the pipeline."
        )
    return {PIPELINE_FILE: _composition(request, movements)}


def _movement(request: Request, options: dict) -> Movement:
    given = options.get("dbt_project") or request.dialog.require(
        f"Folder of the dbt project, with its {PROJECT_FILE}", "dbt_project"
    )
    project = Path(given).expanduser().resolve()
    name = options.get("name") or _project_name(project)
    profiles = options.get("profiles_dir")
    if profiles:
        folder = Path(profiles).expanduser().resolve()
        if not (folder / PROFILES_FILE).is_file():
            raise ApplicationError(f"{profiles} has no {PROFILES_FILE}")
    else:
        folder = project if (project / PROFILES_FILE).is_file() else None
    return Movement(
        identifier(name), project, folder, options.get("target"), options.get("select")
    )


def _project_name(project: Path) -> str:
    """The name in the project's file, which has to be there."""
    file = project / PROJECT_FILE
    if not file.is_file():
        raise ApplicationError(f"{project} has no {PROJECT_FILE}")
    try:
        found = yaml.safe_load(file.read_text(encoding="utf-8"))
    except yaml.YAMLError as error:
        raise ApplicationError(f"Cannot read {file}: {error}") from None
    name = found.get("name") if isinstance(found, dict) else None
    return str(name or project.name)


def _shown(request: Request, folder: Path) -> str:
    """``folder`` from the pipeline's, when it is in the project."""
    root = request.environment_file.parent
    if not folder.is_relative_to(root):
        return folder.as_posix()
    relative = os.path.relpath(folder, request.pipelines / request.given.id)
    return f"${{DEBUSSY__PIPELINE_FOLDER}}/{Path(relative).as_posix()}"


def _composition(request: Request, movements: list[Movement]) -> str:
    names = ", ".join(movement.name for movement in movements)
    lines = [
        "# A dbt transformation written by `debussy new pipeline`.",
        "# Review it: it is yours to change.",
        f"composition_type: {request.type}",
        f"name: {request.name}",
        *request.header(("type:transformation",), f"dbt transformation of {names}"),
        "movements:",
    ]
    for movement in movements:
        lines += [
            f"  - name: {yaml_scalar(movement.name)}",
            "    dbt_run_parameters:",
            f"      dir: {yaml_scalar(_shown(request, movement.project))}",
        ]
        if movement.profiles:
            shown = yaml_scalar(_shown(request, movement.profiles))
            lines.append(f"      profiles_dir: {shown}")
        for key in ("target", "select"):
            if value := getattr(movement, key):
                lines.append(f"      {key}: {yaml_scalar(value)}")
    return "\n".join(lines) + "\n"
