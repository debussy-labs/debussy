"""The local ``dbt.run`` action: ``dbt run`` in a subprocess.

The output of dbt goes to the run's log, a non-zero exit fails the task, and
an interrupted run (Ctrl-C) stops dbt too: dbt runs in a process group of its
own, which gets SIGINT (dbt cancels its queries), then SIGKILL if it has not
ended after ``STOP_TIMEOUT`` seconds. On Windows dbt shares the console, which
sends it the Ctrl-C.

dbt's logs, compiled files and packages go to ``<local home>/dbt/<project>/``
(``DBT_LOG_PATH``, ``DBT_TARGET_PATH`` and ``DBT_PACKAGES_INSTALL_PATH``, as on
Airflow), so the dbt project folder stays clean.
"""

import logging
import os
import shutil
import signal
import subprocess
from pathlib import Path
from typing import IO, Any, cast

from debussy.core.contracts.tasks import RunContext
from debussy.core.local import WINDOWS, local_home
from debussy.engine.dbt import profiles
from debussy.engine.dbt.command import command

log = logging.getLogger(__name__)

#: Seconds dbt has to end after SIGINT before it is killed.
STOP_TIMEOUT = 30

#: The run's values passed to dbt as vars, as text, like the Airflow
#: orchestrator passes its context (``var('logical_date')``).
RUN_VARS = (
    "logical_date",
    "data_interval_start",
    "data_interval_end",
    "ds",
    "ds_nodash",
    "ts",
    "ts_nodash",
    "ts_nodash_with_tz",
    "run_id",
    "run_start",
)


def run_vars(run_context: RunContext | None) -> dict[str, str]:
    """The run's values for dbt's ``--vars``: dates in ISO format, all text."""
    if run_context is None:
        return {}
    values = run_context.template_variables()
    result = {
        name: value.isoformat() if hasattr(value, "isoformat") else str(value)
        for name in RUN_VARS
        if (value := values.get(name)) is not None
    }
    result["dag_id"] = run_context.dag_id
    return result


def work_dir(project_name: str) -> Path:
    """Where dbt writes its files for ``project_name``: ``<local home>/dbt/<name>``."""
    return (local_home() / "dbt" / project_name).resolve()


def dbt_environment(base: Path) -> dict[str, str]:
    """The environment of the dbt process: this one, plus dbt's paths.

    dbt's output goes to the run's log, so it has no colors unless
    ``DBT_USE_COLORS`` says otherwise.
    """
    env = dict(os.environ)
    env.setdefault("DBT_USE_COLORS", "false")
    env["DBT_LOG_PATH"] = str(base / "logs")
    env["DBT_TARGET_PATH"] = str(base / "target")
    env["DBT_PACKAGES_INSTALL_PATH"] = str(base / "dbt_packages")
    return env


def run(
    project_name: str,
    dir: str = ".",
    connection_id: str | None = None,
    profiles_dir: str | None = None,
    target: str | None = None,
    vars: dict | None = None,
    models: str | None = None,
    exclude: str | None = None,
    select: str | None = None,
    dbt_bin: str | None = "dbt",
    verbose: bool | None = True,
    warn_error: bool | None = False,
    full_refresh: bool | None = False,
    data: bool | None = False,
    schema: bool | None = False,
    run_context: RunContext | None = None,
) -> dict[str, Any]:
    """Run ``dbt run`` for the project in ``dir`` and return where its results are.

    ``vars`` are the pipeline's vars plus the run's values (``RUN_VARS`` and
    ``dag_id``), which win, as on Airflow.
    """
    binary = dbt_bin or "dbt"
    if shutil.which(binary) is None:
        raise FileNotFoundError(
            f"dbt not found ({binary}): install dbt with the adapter of your "
            'warehouse, for example pip install "debussy[dbt-duckdb]", or set '
            "dbt_bin to the dbt of another virtual environment"
        )
    base = work_dir(project_name)
    copy = None
    if profiles_dir:
        profiles_dir, copy = profiles.local_profiles(profiles_dir, base, connection_id)
    cmd = command(
        dbt_bin=binary,
        profiles_dir=profiles_dir,
        target=target,
        vars={**(vars or {}), **run_vars(run_context)},
        models=models,
        select=select,
        exclude=exclude,
        warn_error=warn_error,
        full_refresh=full_refresh,
        data=data,
        schema=schema,
    )
    if verbose:
        log.info("%s", " ".join(cmd))
    try:
        returncode = _run(cmd, Path(dir), dbt_environment(base))
    finally:
        if copy is not None:
            # The copy can hold credentials: do not leave it behind.
            copy.unlink(missing_ok=True)
    if returncode:
        raise RuntimeError(f"dbt run failed (exit code {returncode})")
    return {"run_results": str(base / "target" / "run_results.json")}


def _run(cmd: list[str], cwd: Path, env: dict[str, str]) -> int:
    """Run ``cmd``, log its output line by line, and return its exit code."""
    # The command is built from the task's own params, without a shell.
    process = subprocess.Popen(  # noqa: S603
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        cwd=cwd,
        env=env,
        close_fds=True,
        start_new_session=not WINDOWS,
    )
    try:
        with cast(IO[bytes], process.stdout) as output:
            for line in iter(output.readline, b""):
                log.info("%s", line.decode("utf-8", errors="replace").rstrip())
        return process.wait()
    except BaseException:
        # Ctrl-C or any error here: dbt must not keep running on its own.
        stop(process)
        raise


def stop(process: subprocess.Popen) -> None:
    """Stop ``process`` and the ones it started: SIGINT, then SIGKILL."""
    if process.poll() is not None:
        return
    log.warning("Stopping dbt (process group %s)", process.pid)
    if WINDOWS:
        _stop_on_windows(process)
        return
    try:
        os.killpg(process.pid, signal.SIGINT)
        process.wait(timeout=STOP_TIMEOUT)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
    except ProcessLookupError:
        pass


def _stop_on_windows(process: subprocess.Popen) -> None:
    """Wait for dbt, which got the Ctrl-C too, and end it if it does not stop."""
    try:
        process.wait(timeout=STOP_TIMEOUT)
    except subprocess.TimeoutExpired:
        # dbt.exe starts Python as another process: /T ends both.
        subprocess.run(  # noqa: S603
            ["taskkill", "/F", "/T", "/PID", str(process.pid)],  # noqa: S607
            check=False,
            capture_output=True,
        )
        process.wait()
