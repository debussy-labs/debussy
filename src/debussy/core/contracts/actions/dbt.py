"""The dbt action: run a dbt project.

``dbt.run``
    Run ``dbt run`` for the project in ``dir`` (``profiles_dir``, ``target``),
    with the warehouse connection ``connection_id``. ``select`` (with
    ``models``, its deprecated name, merged into it), ``exclude``, ``vars``,
    ``full_refresh``, ``warn_error``, ``verbose`` and ``dbt_bin`` are passed to
    dbt; ``project_name`` names the run in the logs. ``data`` and ``schema``
    must be false: dbt 1.0 removed them.

Both orchestrators implement it, running dbt as a subprocess
(``debussy.engine.dbt``).
"""

from typing import Any

RUN = "dbt.run"

#: Every dbt action.
ACTIONS = (RUN,)

#: Flags of ``dbt.run`` that dbt 1.0 removed (they were ``dbt test``
#: flags): dbt 1.x fails with "No such option".
REMOVED_FLAGS = ("data", "schema")


def removed_flags_error(flags: list[str]) -> str:
    """The message for ``flags`` of ``REMOVED_FLAGS`` set to true."""
    names = " and ".join(f"`{flag}`" for flag in flags)
    return (
        f"dbt_run_parameters: remove {names} (or set them to false): they were "
        "flags of `dbt test` that dbt 1.0 removed, and `dbt run` fails with "
        "them. Choose the models with `select` instead."
    )


def check_flags(**flags: Any) -> None:
    """Raise ``ValueError`` if a flag of ``REMOVED_FLAGS`` is set."""
    enabled = [flag for flag in REMOVED_FLAGS if flags.get(flag)]
    if enabled:
        raise ValueError(removed_flags_error(enabled))
