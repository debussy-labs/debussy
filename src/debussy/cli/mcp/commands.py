"""Run fixed Debussy commands without sharing their output streams with MCP."""

import asyncio
import json
import os
import sys
from pathlib import Path

from debussy.cli.mcp.project import check_text, environment
from debussy.cli.schema import NEW_COLUMNS_QUERY_ERROR
from debussy.core.local import (
    DEFAULT_LOCAL_HOME,
    ENVIRONMENT_FILE_VARIABLE,
    LOCAL_HOME_VARIABLE,
)

_MAX_RESULT = 1_048_576
# Only the structural fields used by the workflow. A future CLI field must not
# start sending diagnostics, connection details or local paths to the client.
_FIELDS = frozenset(
    [
        "ok",
        "workflows",
        "id",
        "tasks",
        "problems",
        "task_id",
        "movements",
        "name",
        "differences",
        "kind",
        "column",
        "declared",
        "source",
        "new_columns",
        "resources",
        "keys",
        "state",
        "dag_id",
        "group",
        "action",
        "upstream",
        "templated",
        "retries",
        "always_run",
    ]
)


def _public(data):
    if isinstance(data, list):
        return [_public(v) for v in data]
    if not isinstance(data, dict):
        return data
    result = {}
    for key, value in data.items():
        if key == "new_columns_error" and value == NEW_COLUMNS_QUERY_ERROR:
            result[key] = NEW_COLUMNS_QUERY_ERROR
        elif key in {"error", "new_columns_error"} and value:
            result[key] = "Check the configured connection and permissions locally"
        elif key in _FIELDS and not (key == "name" and "state" in data):
            result[key] = _public(value)
    return result


async def command(root: Path, *args: str, timeout: int | None = 90) -> dict:
    """Return the CLI exit code and the safe part of a check or plan."""
    env = os.environ.copy()
    if args[:2] != ("new", "project"):
        env[ENVIRONMENT_FILE_VARIABLE] = str(environment(root))
    env["DEBUSSY__DAGS_FOLDER"] = str(root)
    env[LOCAL_HOME_VARIABLE] = str(root / DEFAULT_LOCAL_HOME)
    as_json = "--json" in args
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-I",
        "-m",
        "debussy",
        *args,
        cwd=root,
        env=env,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE if as_json else asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        async with asyncio.timeout(timeout):
            output = b""
            if process.stdout:
                while chunk := await process.stdout.read(65536):
                    output += chunk
                    if len(output) > _MAX_RESULT:
                        raise ValueError("Result too large. Check the pipeline locally")
            code = await process.wait()
    except TimeoutError:
        return {"ok": False, "error": "Command timed out"}
    finally:
        if process.returncode is None:
            process.kill()
            await process.communicate()

    result = {"ok": code == 0, "exit_code": code}
    if code not in (0, 1):
        result["error"] = (
            "Check the project, installed extras and connection ids locally"
        )
    elif as_json:
        try:
            data = _public(json.loads(output))
            check_text(json.dumps(data))
            result["result"] = data
        except (ValueError, RecursionError):
            return {
                "ok": False,
                "exit_code": code,
                "error": "Invalid or unsafe CLI output",
            }
    return result
