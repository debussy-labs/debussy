"""The folder of a project's pipelines."""

import os
import sys
from pathlib import Path

ROOT_VARIABLE = "DEBUSSY__DAGS_FOLDER"


def use_root(folder: str | None = None) -> Path:
    """Make ``folder`` what ``${DEBUSSY__DAGS_FOLDER}`` stands for in this process.

    Without one, it is the variable's value, else the current directory. As on Airflow, a
    pipeline can name Python code in it.
    """
    root = Path(folder or os.environ.get(ROOT_VARIABLE) or Path.cwd()).resolve()
    os.environ[ROOT_VARIABLE] = str(root)
    if str(root) not in sys.path:
        sys.path.append(str(root))
    return root


def shown_path(path: Path) -> str:
    """``path`` from the current directory, when it is in it."""
    try:
        return path.resolve().relative_to(Path.cwd().resolve()).as_posix()
    except ValueError:
        return path.as_posix()
