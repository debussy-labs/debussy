"""The files of a project, as the side bar shows them, without Qt."""

import os
from collections.abc import Iterable
from pathlib import Path

from debussy.application.new.project import PIPELINES_FOLDER
from debussy.core.config.loading import composition_type_of
from debussy.core.local import ENVIRONMENT_FILE_NAMES

#: A project has few files. A folder with more has something else in it.
_MOST_FILES = 300


def environment_file(project: Path) -> Path | None:
    """The environment file of the folder, which makes it a project."""
    files = (project / name for name in ENVIRONMENT_FILE_NAMES)
    return next((file for file in files if file.is_file()), None)


def project_pipelines(project: Path) -> dict[Path, str]:
    """The pipeline files of the project -> their types."""
    found = {}
    for path in sorted((project / PIPELINES_FOLDER).rglob("*")):
        kind = composition_type_of(path)
        if kind:
            found[path] = kind
    return found


def pipeline_name(path: Path, project: Path) -> str:
    """The name of a pipeline in the project: its folder's, or its file's."""
    folder = path.parent.relative_to(project / PIPELINES_FOLDER).as_posix()
    return folder if path.stem == "composition" else f"{folder}/{path.stem}"


def _walk(folder: Path, skip: Iterable[Path] = ()) -> list[Path]:
    """The files of ``folder``, without the hidden ones and the Python environments."""
    found: list[Path] = []
    for name, folders, files in os.walk(folder):
        here = Path(name)
        folders[:] = sorted(
            child
            for child in folders
            if not child.startswith((".", "__"))
            and here / child not in skip
            and not (here / child / "pyvenv.cfg").exists()
        )
        found += (here / file for file in sorted(files) if not file.startswith("."))
        if len(found) >= _MOST_FILES:
            break
    return found[:_MOST_FILES]


def pipeline_files(pipeline: Path, pipelines: Iterable[Path]) -> list[Path]:
    """The files in the folder of ``pipeline``, its own first, without other pipelines."""
    others = set(pipelines)
    return [pipeline, *(file for file in _walk(pipeline.parent) if file not in others)]


def other_files(project: Path) -> list[Path]:
    """The files of the project that are not the environment nor of a pipeline."""
    files = _walk(project, skip=(project / PIPELINES_FOLDER,))
    return [file for file in files if file != environment_file(project)]
