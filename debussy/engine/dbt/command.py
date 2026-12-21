"""The ``dbt run`` command line, shared by every orchestrator."""

import json
from collections.abc import Mapping
from typing import Any

from debussy.core.contracts.actions.dbt import check_flags


def selection(models: str | None, select: str | None) -> str | None:
    """``models`` and ``select`` as one ``--select`` value.

    ``--models`` is deprecated in dbt 1.x and gone in dbt v2. dbt reads a
    selection with spaces as the union of its parts, like the two flags given
    together.
    """
    parts = [part for part in (models, select) if part]
    return " ".join(parts) if parts else None


def command(
    *,
    dbt_bin: str | None = "dbt",
    profiles_dir: str | None = None,
    target: str | None = None,
    vars: Mapping[str, Any] | None = None,
    models: str | None = None,
    select: str | None = None,
    exclude: str | None = None,
    warn_error: bool | None = False,
    full_refresh: bool | None = False,
    data: bool | None = False,
    schema: bool | None = False,
    subcommand: str = "run",
) -> list[str]:
    """The ``dbt run`` command, as a list of arguments (no shell)."""
    check_flags(data=data, schema=schema)
    cmd = [dbt_bin or "dbt"]
    if warn_error:
        cmd.append("--warn-error")
    cmd.append(subcommand)
    options = (
        ("--profiles-dir", profiles_dir),
        ("--target", target),
        ("--vars", json.dumps(vars) if vars is not None else None),
        ("--select", selection(models, select)),
        ("--exclude", exclude),
    )
    for flag, value in options:
        if value is not None:
            cmd.extend([flag, value])
    if full_refresh:
        cmd.append("--full-refresh")
    return cmd
