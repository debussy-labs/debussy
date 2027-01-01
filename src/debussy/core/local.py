"""The project root, and the local home: the folder where local runs keep their files.

The project root is the folder of the environment file: ``DEBUSSY_ENVIRONMENT_FILE``, else
the nearest ``environment.yaml`` in the current directory or a parent. The local home is
``.debussy/local`` in it, or in the current directory outside a project; the
``DEBUSSY__LOCAL__HOME`` variable moves it. It holds::

    .debussy/local/
    ├── data/               # the data of local runs
    │   ├── storage/        # cloud storage with no cloud (debussy run --local)
    │   ├── warehouse.duckdb  # the local warehouse (debussy.provider.cloud.nocloud)
    │   └── sources/        # source databases of the examples (sakila.db)
    └── runs/               # the JSON summary of each debussy run

Nothing here creates the folders: whoever writes a file creates its folder.
"""

import ntpath
import os
import re
from pathlib import Path

LOCAL_HOME_VARIABLE = "DEBUSSY__LOCAL__HOME"
#: Whether this is Windows itself (WSL is a Linux).
WINDOWS = os.name == "nt"
_DRIVE = re.compile(r"[A-Za-z]:[\\/]")
DEFAULT_LOCAL_HOME = Path(".debussy/local")
ENVIRONMENT_FILE_NAMES = ("environment.yaml", "environment.yml")
#: The environment file of the project, wherever the command runs.
ENVIRONMENT_FILE_VARIABLE = "DEBUSSY_ENVIRONMENT_FILE"


def nearest_environment_file(folder: Path) -> Path | None:
    """The nearest ``environment.yaml`` in ``folder`` or a parent."""
    folder = folder.resolve()
    for candidate_dir in (folder, *folder.parents):
        for name in ENVIRONMENT_FILE_NAMES:
            if (candidate_dir / name).is_file():
                return candidate_dir / name
    return None


def project_root() -> Path | None:
    """The folder of the project's environment file, or ``None`` outside a project."""
    given = os.environ.get(ENVIRONMENT_FILE_VARIABLE)
    if given:
        return Path(given).expanduser().resolve().parent
    found = nearest_environment_file(Path.cwd())
    return found.parent if found else None


def local_home() -> Path:
    """``$DEBUSSY__LOCAL__HOME``, else ``.debussy/local`` in the project root.

    It is relative when it is in the current directory.
    """
    home = os.environ.get(LOCAL_HOME_VARIABLE)
    if home:
        return Path(os.path.expanduser(home))
    root = project_root()
    if root is None or root == Path.cwd().resolve():
        return DEFAULT_LOCAL_HOME
    return root / DEFAULT_LOCAL_HOME


def in_local_home(path: str) -> str:
    """``path``, in the local home when it is a relative one under ``.debussy/local``.

    So the buckets ``debussy init`` writes with no cloud stay with the rest of the local
    home, whatever the current directory.
    """
    if not Path(path).is_relative_to(DEFAULT_LOCAL_HOME):
        return path
    return (local_home() / Path(path).relative_to(DEFAULT_LOCAL_HOME)).as_posix()


def has_drive(path: str) -> bool:
    """Whether ``path`` starts with a Windows drive, such as ``C:/data``."""
    return _DRIVE.match(path) is not None


def system_path(path: str) -> str:
    """``path``, or the path of a ``file://`` URI, with names that this system takes.

    Windows does not allow ``:`` in a name, and the folders of a raw table have times in
    theirs (``_ts_logical=2026-01-01 00:00:00``). There it is written ``%3A``, which
    readers of Hive partitions turn back into ``:``.
    """
    path = path.removeprefix("file://")
    if not WINDOWS:
        return path
    if has_drive(path[1:]):  # file:///C:/data
        path = path[1:]
    drive, rest = ntpath.splitdrive(path)
    return drive + rest.replace(":", "%3A")


def local_data() -> Path:
    """The data of local runs: ``<home>/data``."""
    return local_home() / "data"


def local_storage() -> Path:
    """The folder that stands in for cloud storage: ``<home>/data/storage``."""
    return local_data() / "storage"


def local_runs() -> Path:
    """Where ``debussy run`` writes its summaries: ``<home>/runs``."""
    return local_home() / "runs"
