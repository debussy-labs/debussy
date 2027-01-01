"""The profiles file: a private copy, and the local targets filled by providers.

A copy of ``profiles.yml`` can hold credentials, so it is written in a
folder only this user can open (0700), as a file only this user can read
(0600), and removed when dbt ends. Windows has no such modes: the folder is for
its user when Python creates it (0700, since Python 3.12.4), and the file has
the access of the folder.

Locally, a target can leave out what Debussy already knows (the credentials
of the warehouse connection, the DuckDB file). Each provider declares, in
``DBT_PROFILES``, a dbt adapter type -> ``"module:function"`` that takes a
target and the pipeline's warehouse connection id, and returns the target
filled, or ``None`` when it has nothing to change.
"""

import os
from pathlib import Path
from typing import Any

from yaml import safe_dump
from yaml_env_var_parser import load as yaml_load

from debussy.core.config.loading import import_object
from debussy.core.local import WINDOWS
from debussy.registry.providers import declared

PROFILES_FILE = "profiles.yml"


def private_directory(path: Path) -> None:
    """Create ``path`` so that only this user can open it.

    A directory that is a link or belongs to another user is refused
    (``PermissionError``): the path can be predictable and in a shared folder.
    """
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    if path.is_symlink() or not (WINDOWS or path.lstat().st_uid == os.getuid()):
        raise PermissionError(f"{path} is not a directory of this user")
    if not WINDOWS:
        path.chmod(0o700)


def write_private(path: Path, content: dict) -> None:
    """Write ``content`` as YAML to ``path``, readable by this user only."""
    private_directory(path.parent)
    # 0600, also for a file an earlier version left with the default mode.
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC
    if not WINDOWS:
        flags |= os.O_NOFOLLOW
    descriptor = os.open(path, flags, 0o600)
    if not WINDOWS:
        os.fchmod(descriptor, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        safe_dump(content, handle)


def read(path: Path) -> dict:
    """The profiles file at ``path``, with ``${VAR}`` replaced."""
    with open(path, encoding="utf-8") as handle:
        return yaml_load(handle) or {}


def targets(content: dict):
    """Every output target of the profiles file, as dicts to change in place."""
    for name, profile in content.items():
        # The top-level ``config`` block of dbt < 1.8 is not a profile.
        if name == "config" or not isinstance(profile, dict):
            continue
        yield from (profile.get("outputs") or {}).values()


def fill_local_targets(content: dict, connection_id: str | None) -> bool:
    """Let each provider fill the targets of its adapter; ``True`` if any changed."""
    fillers = declared("DBT_PROFILES")
    changed = False
    for target in targets(content):
        path = fillers.get(str(target.get("type", "")).lower())
        if path is None:
            continue
        filled = import_object(path)(dict(target), connection_id)
        if filled is not None and filled != target:
            target.clear()
            target.update(filled)
            changed = True
    return changed


def local_profiles(
    profiles_dir: str, work_dir: Path, connection_id: str | None
) -> tuple[str, Path | None]:
    """The profiles folder to give dbt locally, and the copy to remove after it.

    When no provider changes a target, it is ``profiles_dir`` itself and no
    copy is written.
    """
    content: Any = read(Path(profiles_dir) / PROFILES_FILE)
    if not fill_local_targets(content, connection_id):
        return profiles_dir, None
    copy = work_dir / PROFILES_FILE
    write_private(copy, content)
    return str(work_dir), copy
