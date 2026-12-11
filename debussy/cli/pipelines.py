"""``debussy validate``, ``debussy plan`` and ``debussy run``: load a pipeline,
build its local plan, and check, show or run it."""

import argparse
import json
import logging
import os
import re
import runpy
import sys
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

from debussy.cli.environment import (
    ENVIRONMENT_FILE_VARIABLE,
    environment_file_given,
    find_environment_file,
)
from debussy.cli.errors import EXIT_FAILED, EXIT_OK, CliError
from debussy.core.config.loading import (
    YAML_SUFFIXES,
    import_object,
    load_yaml_pipeline,
    python_pipeline,
)
from debussy.core.contracts.tasks import RunContext
from debussy.core.contracts.workflow import build_workflow
from debussy.core.local import local_runs, local_storage
from debussy.orchestrator.local import (
    LocalWorkflowService,
    Plan,
    PlanNotRunnable,
    RunResult,
    TaskState,
    run_plan,
    validate_plan,
)
from debussy.provider.cloud import nocloud
from debussy.provider.routing import warehouse as warehouses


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


def build_plan(target: str, environment_file: str | None) -> Plan:
    """Load a pipeline and build its local plan."""
    if _is_yaml(target):
        path = Path(target)
        if not path.is_file():
            raise CliError(f"No such file: {target}")
        environment = environment_file_given(environment_file) or find_environment_file(
            path
        )
        if environment is None:
            raise CliError(
                f"No environment.yaml found next to {target} or in its parent "
                f"folders; pass --env or set {ENVIRONMENT_FILE_VARIABLE}"
            )
        config, composition_cls = load_yaml_pipeline(path, environment)
    else:
        config, composition_cls = python_pipeline(load_python_target(target))
    plan = build_workflow(config, composition_cls, LocalWorkflowService())
    if not isinstance(plan, Plan):
        raise CliError(f"{target} did not build one pipeline")
    return plan


def parse_datetime(value: str) -> datetime:
    """An ISO date or datetime. Naive values are taken as UTC."""
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"not an ISO date or datetime: {value!r}"
        ) from None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def parse_setting(value: str) -> tuple[str, str]:
    """``key=value``, both strings."""
    key, sep, raw = value.partition("=")
    if not sep or not key:
        raise argparse.ArgumentTypeError(f"expected key=value, got {value!r}")
    return key, raw


def parse_param(value: str) -> tuple[str, object]:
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
    return local_runs() / dag_id / f"{safe_run_id}.json"


def _selection(args, plan: Plan, previous) -> set | None:
    """The task ids a partial run selects, or None for every task."""
    if not (args.only or args.from_tasks):
        if previous is None:
            return None
        succeeded = {
            task.task_id for task in previous.tasks if task.state is TaskState.SUCCESS
        }
        return set(plan.tasks) - succeeded
    selected = plan.select(args.only) if args.only else set()
    if args.from_tasks:
        selected |= plan.downstream_of(plan.select(args.from_tasks))
    return selected


def _run_context(args, plan: Plan, previous) -> RunContext:
    if previous is None:
        return RunContext(
            logical_date=args.logical_date or datetime.now(UTC),
            data_interval_start=args.data_interval_start,
            data_interval_end=args.data_interval_end,
            run_id=args.run_id or "",
            dag_id=plan.dag_id,
            params=dict(args.param),
        )
    if args.logical_date or args.data_interval_start or args.data_interval_end:
        raise CliError("--resume reuses the earlier run's dates; drop the date options")
    if args.run_id and args.run_id != previous.run_id:
        raise CliError("--resume reuses the earlier run's run id; drop --run-id")
    if previous.dag_id != plan.dag_id:
        raise CliError(
            f"{args.resume} is a run of {previous.dag_id!r}, not {plan.dag_id!r}"
        )
    context = previous.context
    return replace(context, params={**context.params, **dict(args.param)})


def cmd_run(args, out) -> int:
    logging.basicConfig(
        level=logging.WARNING if args.quiet else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stderr,
    )
    storage_root, warehouse = args.storage_root, args.warehouse
    if args.local:
        storage_root = storage_root or local_storage()
        warehouse = warehouse or nocloud.default_warehouse_path()
    if storage_root:
        os.environ[nocloud.STORAGE_ROOT_VARIABLE] = str(Path(storage_root).resolve())
    if warehouse:
        os.environ[nocloud.WAREHOUSE_VARIABLE] = str(Path(warehouse).resolve())
    plan = build_plan(args.pipeline, args.env)
    # Before any task writes a file: without a warehouse, the run uses DuckDB
    # and, unless one is set, the local storage folder.
    warehouses.use_local_defaults()
    try:
        previous = RunResult.read(args.resume) if args.resume else None
    except (OSError, ValueError, KeyError) as error:
        raise CliError(f"Cannot read the run summary {args.resume}: {error}") from None
    context = _run_context(args, plan, previous)
    selected = _selection(args, plan, previous)
    if selected is not None and not selected:
        print(f"{plan.dag_id}: nothing to run, every task already succeeded", file=out)
        return EXIT_OK
    try:
        result = run_plan(
            plan,
            context,
            retry_delay=args.retry_delay,
            select=selected,
            previous=previous,
        )
    except PlanNotRunnable as error:
        print(str(error), file=out)
        return EXIT_FAILED
    if args.summary or not args.resume:
        summary_path = _summary_path(args, plan.dag_id, result.run_id)
    else:
        summary_path = Path(args.resume)
    path = result.write(summary_path)
    counts = {}
    for task in result.tasks:
        counts[task.state.value] = counts.get(task.state.value, 0) + 1
    detail = ", ".join(f"{count} {state}" for state, count in sorted(counts.items()))
    print(f"{plan.dag_id}: {result.state} ({detail}). Summary: {path}", file=out)
    for task in result.tasks:
        if task.error and (selected is None or task.task_id in selected):
            print(f"  {task.task_id}: {task.error}", file=out)
    return EXIT_OK if result.succeeded else EXIT_FAILED
