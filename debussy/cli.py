"""The ``debussy`` command: validate, plan and run pipelines locally.

    debussy validate pipelines/sales.yaml
    debussy plan pipelines/sales.yaml [--json]
    debussy run pipelines/sales.yaml --logical-date 2026-11-26 --param table=film

A pipeline is a YAML file with a ``composition_type`` key, or a pipeline
defined in Python, given as ``path/to/file.py:name`` or ``package.module:name``
(a config object, or a ``(config, composition class)`` pair).

Exit codes: 0 success, 1 the pipeline failed or is not valid, 2 usage or load
error.
"""

import argparse
import json
import logging
import os
import re
import runpy
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional, Sequence, Tuple

from debussy import __version__
from debussy.backends.local import (
    LocalWorkflowService,
    Plan,
    PlanNotRunnable,
    run_plan,
    validate_plan,
)
from debussy.core.pipelines import (
    YAML_SUFFIXES,
    build_workflow,
    import_object,
    load_yaml_pipeline,
    python_pipeline,
)
from debussy.core.tasks import RunContext

ENVIRONMENT_FILE_NAMES = ("environment.yaml", "environment.yml")
DEFAULT_RUNS_DIR = Path(".debussy") / "runs"

EXIT_OK, EXIT_FAILED, EXIT_USAGE = 0, 1, 2


class CliError(Exception):
    """An error the CLI reports in one line, with exit code 2."""


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------
def find_environment_file(pipeline_file: Path) -> Optional[Path]:
    """The nearest ``environment.yaml`` in the pipeline's folder or a parent,
    stopping at the current directory when the pipeline is under it."""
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


def _is_yaml(target: str) -> bool:
    return target.lower().endswith(YAML_SUFFIXES)


def load_python_target(target: str):
    """The object a ``file.py:name`` or ``module:name`` target names."""
    location, _, name = target.rpartition(":")
    if not location or not name:
        raise CliError(f"Expected a YAML file, file.py:name or module:name: {target}")
    if location.endswith(".py"):
        path = Path(location)
        if not path.is_file():
            raise CliError(f"No such file: {location}")
        namespace = runpy.run_path(str(path))
        try:
            return namespace[name]
        except KeyError:
            raise CliError(f"{location} defines no {name!r}") from None
    return import_object(target)


def build_plan(target: str, environment_file: Optional[str]) -> Plan:
    """Load a pipeline and build its local plan."""
    if _is_yaml(target):
        path = Path(target)
        if not path.is_file():
            raise CliError(f"No such file: {target}")
        environment = (
            Path(environment_file) if environment_file else find_environment_file(path)
        )
        if environment is None:
            raise CliError(
                f"No environment.yaml found next to {target} or in its parent "
                "folders; pass --env"
            )
        config, composition_cls = load_yaml_pipeline(path, environment)
    else:
        config, composition_cls = python_pipeline(load_python_target(target))
    plan = build_workflow(config, composition_cls, LocalWorkflowService())
    if not isinstance(plan, Plan):
        raise CliError(f"{target} did not build one pipeline")
    return plan


# ---------------------------------------------------------------------------
# Arguments
# ---------------------------------------------------------------------------
def parse_datetime(value: str) -> datetime:
    """An ISO date or datetime. Naive values are taken as UTC."""
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"not an ISO date or datetime: {value!r}"
        ) from None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def parse_param(value: str) -> Tuple[str, object]:
    """``key=value``. An integer, a decimal number, ``true`` or ``false``
    becomes that type; anything else stays a string."""
    key, sep, raw = value.partition("=")
    if not sep or not key:
        raise argparse.ArgumentTypeError(f"expected key=value, got {value!r}")
    if raw.lower() in ("true", "false"):
        return key, raw.lower() == "true"
    for convert in (int, float):
        try:
            return key, convert(raw)
        except ValueError:
            pass
    return key, raw


def _add_pipeline_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "pipeline", help="pipeline YAML file, or file.py:name / module:name"
    )
    parser.add_argument(
        "--env",
        metavar="FILE",
        help="environment YAML (default: the nearest environment.yaml next to "
        "the pipeline or in a parent folder)",
    )
    parser.add_argument(
        "--root",
        metavar="DIR",
        help="the folder ${DEBUSSY__DAGS_FOLDER} stands for in the YAML "
        "(default: $DEBUSSY__DAGS_FOLDER, else the current directory)",
    )


def make_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="debussy",
        description="Validate, plan and run Debussy pipelines locally, without "
        "Airflow.",
    )
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")

    validate = commands.add_parser(
        "validate", help="check that the pipeline loads and can run locally"
    )
    _add_pipeline_arguments(validate)

    plan = commands.add_parser("plan", help="print the tasks in the order they run")
    _add_pipeline_arguments(plan)
    plan.add_argument("--json", action="store_true", help="print the plan as JSON")

    run = commands.add_parser("run", help="run the pipeline in this process")
    _add_pipeline_arguments(run)
    run.add_argument(
        "--logical-date",
        type=parse_datetime,
        metavar="DATE",
        help="the date the run is for, ISO format (default: now, UTC)",
    )
    run.add_argument(
        "--data-interval-start",
        type=parse_datetime,
        metavar="DATE",
        help="start of the data interval (default: the logical date)",
    )
    run.add_argument(
        "--data-interval-end",
        type=parse_datetime,
        metavar="DATE",
        help="end of the data interval (default: the logical date)",
    )
    run.add_argument(
        "--param",
        type=parse_param,
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="a run parameter, available as {{ params.KEY }} (repeatable)",
    )
    run.add_argument("--run-id", help="identifies the run (default: local__<start>)")
    run.add_argument(
        "--summary",
        metavar="FILE",
        help=f"where to write the JSON run summary (default: "
        f"{DEFAULT_RUNS_DIR}/<pipeline>/<run id>.json)",
    )
    run.add_argument(
        "--retry-delay",
        type=float,
        default=0.0,
        metavar="SECONDS",
        help="wait between the attempts of a failed task (default: 0)",
    )
    run.add_argument(
        "-q", "--quiet", action="store_true", help="log only warnings and errors"
    )
    return parser


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------
def render_plan(plan: Plan) -> str:
    """The tasks in run order, numbered, each with its action and the numbers
    of the tasks it waits for."""
    tasks = plan.to_dict()["tasks"]
    numbers = {task["id"]: index for index, task in enumerate(tasks, start=1)}
    width = len(str(len(tasks)))
    lines = [f"Pipeline {plan.dag_id}: {len(tasks)} tasks"]
    for task in tasks:
        line = f"{numbers[task['id']]:>{width}}. {task['id']}  [{task['action']}]"
        notes = []
        if task["upstream"]:
            after = ", ".join(str(numbers[up]) for up in task["upstream"])
            notes.append(f"after {after}")
        if task["retries"]:
            notes.append(f"retries {task['retries']}")
        if task["always_run"]:
            notes.append("always runs")
        if notes:
            line += f"  ({'; '.join(notes)})"
        lines.append(line)
    return "\n".join(lines)


def cmd_validate(args, out) -> int:
    plan = build_plan(args.pipeline, args.env)
    problems = validate_plan(plan)
    if problems:
        print(
            f"{plan.dag_id}: {len(problems)} problem(s), it cannot run locally:",
            file=out,
        )
        for problem in problems:
            print(f"  {problem}", file=out)
        return EXIT_FAILED
    print(f"{plan.dag_id}: valid, {len(plan.tasks)} tasks can run locally", file=out)
    return EXIT_OK


def cmd_plan(args, out) -> int:
    plan = build_plan(args.pipeline, args.env)
    if args.json:
        data = plan.to_dict()
        data["problems"] = [
            {"task_id": problem.task_id, "message": problem.message}
            for problem in validate_plan(plan)
        ]
        print(json.dumps(data, indent=2), file=out)
    else:
        print(render_plan(plan), file=out)
        problems = validate_plan(plan)
        if problems:
            print(f"\nCannot run locally ({len(problems)} problem(s)):", file=out)
            for problem in problems:
                print(f"  {problem}", file=out)
    return EXIT_OK


def _summary_path(args, dag_id: str, run_id: str) -> Path:
    if args.summary:
        return Path(args.summary)
    safe_run_id = re.sub(r"[^A-Za-z0-9_.-]+", "-", run_id)
    return DEFAULT_RUNS_DIR / dag_id / f"{safe_run_id}.json"


def cmd_run(args, out) -> int:
    logging.basicConfig(
        level=logging.WARNING if args.quiet else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stderr,
    )
    plan = build_plan(args.pipeline, args.env)
    context = RunContext(
        logical_date=args.logical_date or datetime.now(timezone.utc),
        data_interval_start=args.data_interval_start,
        data_interval_end=args.data_interval_end,
        run_id=args.run_id or "",
        dag_id=plan.dag_id,
        params=dict(args.param),
    )
    try:
        result = run_plan(plan, context, retry_delay=args.retry_delay)
    except PlanNotRunnable as error:
        print(str(error), file=out)
        return EXIT_FAILED
    path = result.write(_summary_path(args, plan.dag_id, result.run_id))
    counts = {}
    for task in result.tasks:
        counts[task.state.value] = counts.get(task.state.value, 0) + 1
    detail = ", ".join(f"{count} {state}" for state, count in sorted(counts.items()))
    print(f"{plan.dag_id}: {result.state} ({detail}). Summary: {path}", file=out)
    for task in result.tasks:
        if task.error:
            print(f"  {task.task_id}: {task.error}", file=out)
    return EXIT_OK if result.succeeded else EXIT_FAILED


COMMANDS = {"validate": cmd_validate, "plan": cmd_plan, "run": cmd_run}


def main(argv: Optional[Sequence[str]] = None, out=None) -> int:
    out = out or sys.stdout
    args = make_parser().parse_args(argv)
    root = args.root or os.environ.get("DEBUSSY__DAGS_FOLDER") or os.getcwd()
    os.environ["DEBUSSY__DAGS_FOLDER"] = str(Path(root).resolve())
    try:
        return COMMANDS[args.command](args, out)
    except (CliError, FileNotFoundError, ValueError, ImportError) as error:
        print(f"debussy: error: {error}", file=sys.stderr)
        return EXIT_USAGE


def entry_point() -> None:  # pragma: no cover - console script
    sys.exit(main())


__all__: List[str] = ["main", "make_parser", "build_plan", "render_plan"]
