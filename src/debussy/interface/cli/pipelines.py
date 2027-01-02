"""``debussy validate``, ``debussy plan`` and ``debussy run``."""

import argparse
import logging
import sys
from collections import Counter
from datetime import UTC, datetime

from debussy.application.pipelines import build_plans, plan_to_dict, validate
from debussy.application.runs import LOG_FORMAT, RunOutcome, RunRequest, run
from debussy.interface.cli.errors import EXIT_FAILED, EXIT_OK
from debussy.interface.cli.graph import RENDERERS, render_graph
from debussy.interface.cli.output import print_json
from debussy.orchestrator.local import Plan, validate_plan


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
    """Parse a ``key=value`` parameter.

    An integer, a decimal number, ``true`` or ``false`` becomes that type; anything else
    stays a string.
    """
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


PLAN_FORMATS = ("text", "json", *RENDERERS, "sql")


def render_sql(plan: Plan) -> str:
    """The query of each task that has one, in run order, as the plan has it.

    Its templates are filled when it runs.
    """
    return "\n\n".join(
        f"-- {task.spec.params.get('destination_table') or task.id}\n"
        f"{task.spec.params['sql'].strip().removesuffix(';')};"
        for task in plan.topological_order()
        if isinstance(task.spec.params.get("sql"), str)
    )


def render_plan(plan: Plan) -> str:
    """The tasks in run order, numbered.

    Each has its action and the numbers of the tasks it waits for.
    """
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
    validation = validate(build_plans(args.pipeline, args.env, args.movement))
    code = EXIT_OK if validation.ok else EXIT_FAILED
    if args.json:
        print_json(validation.to_dict(), out)
        return code
    for workflow in validation.workflows:
        if workflow.ok:
            print(
                f"{workflow.id}: valid, {workflow.tasks} tasks can run locally",
                file=out,
            )
            continue
        print(
            f"{workflow.id}: {len(workflow.problems)} problem(s), it cannot run "
            "locally:",
            file=out,
        )
        for problem in workflow.problems:
            print(f"  {problem}", file=out)
    return code


def cmd_plan(args, out) -> int:
    plans = build_plans(args.pipeline, args.env, args.movement)
    if args.format == "json":
        data = [plan_to_dict(plan) for plan in plans]
        print_json(data[0] if len(data) == 1 else data, out)
        return EXIT_OK
    for index, plan in enumerate(plans):
        if index:
            print(file=out)
        if args.format == "sql":
            print(render_sql(plan), file=out)
        elif args.format in RENDERERS:
            print(render_graph(plan, args.format), file=out)
            if args.format == "tree":
                _print_problems(plan, out)
        else:
            print(render_plan(plan), file=out)
            _print_problems(plan, out)
    return EXIT_OK


def _print_problems(plan: Plan, out) -> None:
    problems = validate_plan(plan)
    if problems:
        print(f"\nCannot run locally ({len(problems)} problem(s)):", file=out)
        for problem in problems:
            print(f"  {problem}", file=out)


def cmd_run(args, out) -> int:
    shown = logging.StreamHandler(sys.stderr)
    shown.setLevel(logging.WARNING if args.quiet else logging.INFO)
    # The file of the log has it all.
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT, handlers=[shown])
    request = RunRequest(
        pipeline=args.pipeline,
        environment_file=args.env,
        movement=args.movement,
        logical_date=args.logical_date,
        data_interval_start=args.data_interval_start,
        data_interval_end=args.data_interval_end,
        params=dict(args.param),
        run_id=args.run_id,
        summary=args.summary,
        only=tuple(args.only),
        from_tasks=tuple(args.from_tasks),
        resume=args.resume,
        retry_delay=args.retry_delay,
        storage_root=args.storage_root,
        warehouse=args.warehouse,
        local=args.local,
    )
    code = EXIT_OK
    for outcome in run(request):
        _print_outcome(outcome, out)
        if not outcome.ok:
            code = EXIT_FAILED
    return code


def _print_outcome(outcome: RunOutcome, out) -> None:
    if outcome.not_runnable:
        print(outcome.not_runnable, file=out)
        return
    if outcome.result is None:
        print(f"{outcome.id}: nothing to run, every task already succeeded", file=out)
        return
    counts = Counter(task.state.value for task in outcome.result.tasks)
    detail = ", ".join(f"{count} {state}" for state, count in sorted(counts.items()))
    print(
        f"{outcome.id}: {outcome.result.state} ({detail}). Summary: {outcome.summary}",
        file=out,
    )
    for task in outcome.failed:
        print(f"  {task.task_id}: {task.error}", file=out)
