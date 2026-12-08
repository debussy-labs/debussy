"""The ``debussy`` command: validate, plan and run pipelines locally.

    debussy validate pipelines/sales.yaml
    debussy plan pipelines/sales.yaml [--json]
    debussy run pipelines/sales.yaml --logical-date 2026-11-26 --param table=film
    debussy run pipelines/sales.yaml --resume .debussy/local/runs/sales/<run id>.json
    debussy run pipelines/sales.yaml --local
    debussy run pipelines/sales.yaml --storage-root lake --warehouse dw.duckdb
    debussy init [environment.yaml] [--no-input] [--set project=my-project]
    debussy env check | debussy env create [--yes]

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
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

from debussy import __version__
from debussy.core.config import environment_init
from debussy.core.config.config_environment import ConfigEnvironment
from debussy.core.local import (
    LOCAL_HOME_VARIABLE,
    local_runs,
    local_storage,
    local_warehouse,
)
from debussy.core.pipelines import (
    YAML_SUFFIXES,
    build_workflow,
    import_object,
    load_yaml_pipeline,
    python_pipeline,
)
from debussy.core.tasks import RunContext
from debussy.orchestrator.local import (
    LocalWorkflowService,
    Plan,
    PlanNotRunnable,
    RunResult,
    TaskState,
    run_plan,
    validate_plan,
)
from debussy.provider import nocloud, warehouses

ENVIRONMENT_FILE_NAMES = ("environment.yaml", "environment.yml")
#: The environment file to use when ``--env`` is not given.
ENVIRONMENT_FILE_VARIABLE = "DEBUSSY_ENVIRONMENT_FILE"

EXIT_OK, EXIT_FAILED, EXIT_USAGE = 0, 1, 2


class CliError(Exception):
    """An error the CLI reports in one line, with exit code 2."""


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------
def find_environment_file(pipeline_file: Path) -> Path | None:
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


def nearest_environment_file(folder: Path) -> Path | None:
    """The nearest ``environment.yaml`` in ``folder`` or a parent."""
    folder = folder.resolve()
    for candidate_dir in (folder, *folder.parents):
        for name in ENVIRONMENT_FILE_NAMES:
            if (candidate_dir / name).is_file():
                return candidate_dir / name
    return None


def environment_file_given(explicit: str | None) -> Path | None:
    """``--env``, else ``$DEBUSSY_ENVIRONMENT_FILE``, else ``None``."""
    value = explicit or os.environ.get(ENVIRONMENT_FILE_VARIABLE)
    return Path(value).expanduser() if value else None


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


def _add_pipeline_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "pipeline", help="pipeline YAML file, or file.py:name / module:name"
    )
    parser.add_argument(
        "--env",
        metavar="FILE",
        help=f"environment YAML (default: ${ENVIRONMENT_FILE_VARIABLE}, else "
        "the nearest environment.yaml next to the pipeline or in a parent folder)",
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
        add_help=False,
        description="Write an environment file and check its buckets and datasets, "
        "then plan, validate and run Debussy pipelines locally, without Airflow.",
    )
    parser.add_argument(
        "-h", "--help", action="help", help="show the commands and exit"
    )
    parser.add_argument(
        "-v",
        "--version",
        action="version",
        version=f"debussy {__version__}",
        help="show the version and exit",
    )
    commands = parser.add_subparsers(dest="command", metavar="COMMAND")

    init = commands.add_parser(
        "init",
        help="write a new environment file, asking for its values",
        description="Write a new environment file. Asks for the provider, the "
        "warehouse and where each layer lives, with defaults: press Enter to "
        "accept one.",
    )
    init.add_argument(
        "file",
        nargs="?",
        default=ENVIRONMENT_FILE_NAMES[0],
        help=f"the file to write (default: {ENVIRONMENT_FILE_NAMES[0]})",
    )
    init.add_argument(
        "--set",
        dest="values",
        type=parse_setting,
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="answer a question without asking, e.g. project=my-project or "
        "provider=none (repeatable)",
    )
    init.add_argument(
        "--no-input",
        action="store_true",
        help="ask nothing: use the --set values and the defaults",
    )
    init.add_argument(
        "--force", action="store_true", help="overwrite the file if it exists"
    )

    env = commands.add_parser(
        "env",
        help="check the environment's buckets and schemas, and create the missing ones",
    )
    env_commands = env.add_subparsers(
        dest="env_command", required=True, metavar="ACTION"
    )
    for name, text in (
        ("check", "list the environment's buckets and schemas, and which exist"),
        ("create", "create the missing buckets and schemas, after asking"),
    ):
        action = env_commands.add_parser(name, help=text, description=text)
        action.add_argument(
            "--env",
            metavar="FILE",
            help=f"environment YAML (default: ${ENVIRONMENT_FILE_VARIABLE}, else "
            "the nearest environment.yaml in this folder or a parent)",
        )
        if name == "create":
            action.add_argument(
                "--yes", action="store_true", help="create without asking"
            )

    plan = commands.add_parser("plan", help="print the tasks in the order they run")
    _add_pipeline_arguments(plan)
    plan.add_argument("--json", action="store_true", help="print the plan as JSON")

    validate = commands.add_parser(
        "validate", help="check that the pipeline loads and can run locally"
    )
    _add_pipeline_arguments(validate)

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
        help="where to write the JSON run summary (default: "
        "runs/<pipeline>/<run id>.json in the local home, .debussy/local or "
        f"${LOCAL_HOME_VARIABLE})",
    )
    run.add_argument(
        "--only",
        action="append",
        default=[],
        metavar="TASK",
        help="run only this task: a task id or a pattern such as '*.LoadMotif.*'"
        " (repeatable)",
    )
    run.add_argument(
        "--from",
        dest="from_tasks",
        action="append",
        default=[],
        metavar="TASK",
        help="run this task and every task after it (repeatable)",
    )
    run.add_argument(
        "--resume",
        metavar="SUMMARY",
        help="continue an earlier run from its JSON summary: same dates, run"
        " start, run id and params, earlier results kept. Without --only or"
        " --from, runs the tasks that did not succeed. The summary is updated"
        " in place unless --summary is given",
    )
    run.add_argument(
        "--retry-delay",
        type=float,
        default=0.0,
        metavar="SECONDS",
        help="wait between the attempts of a failed task (default: 0)",
    )
    run.add_argument(
        "--storage-root",
        metavar="DIR",
        help="read and write gs://<bucket>/<path> as DIR/<bucket>/<path> "
        f"instead of Cloud Storage (sets {nocloud.STORAGE_ROOT_VARIABLE})",
    )
    run.add_argument(
        "--warehouse",
        metavar="FILE",
        help="run the warehouse actions on this DuckDB file instead of the "
        f"environment's warehouse (sets {nocloud.WAREHOUSE_VARIABLE}; needs "
        "debussy[nocloud])",
    )
    run.add_argument(
        "--local",
        action="store_true",
        help="run with no cloud in the local home (.debussy/local, or "
        f"${LOCAL_HOME_VARIABLE}): --storage-root <home>/storage and "
        "--warehouse <home>/warehouse.duckdb, unless given",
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
        warehouse = warehouse or local_warehouse()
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


def cmd_init(args, out, ask_input=input) -> int:
    path = Path(args.file)
    if path.exists() and not args.force:
        raise CliError(f"{path} exists: pass --force to overwrite it")
    given = dict(args.values)
    unknown = sorted(
        set(given) - {question.key for question in environment_init.QUESTIONS}
    )
    if unknown:
        raise CliError(
            f"init has no question {', '.join(unknown)}: the keys are "
            f"{', '.join(question.key for question in environment_init.QUESTIONS)}"
        )

    def ask(question, default):
        if args.no_input:
            return default
        choices = f" ({'/'.join(question.choices)})" if question.choices else ""
        try:
            return ask_input(f"{question.text}{choices} [{default}]: ").strip()
        except EOFError:  # input ended: keep the defaults
            return default

    environment = environment_init.build_environment(
        environment_init.ask_all(ask, given)
    )
    # Write only an environment that loads.
    ConfigEnvironment.load_from_dict(environment, source=str(path))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(environment_init.render_environment(environment))
    ConfigEnvironment.load_from_file(str(path))
    print(
        f"Wrote {path}. Check it, then: debussy validate <pipeline> --env {path}",
        file=out,
    )
    return EXIT_OK


def _environment_for_env_command(args, out) -> ConfigEnvironment:
    path = environment_file_given(args.env) or nearest_environment_file(Path.cwd())
    if path is None:
        raise CliError(
            "No environment.yaml in this folder or its parents; pass --env or "
            f"set {ENVIRONMENT_FILE_VARIABLE}"
        )
    print(f"Environment: {path.resolve()}", file=out)
    return ConfigEnvironment.load_from_file(str(path))


def _print_resources(found, out) -> None:
    for resource in found:
        line = f"  {resource.state:<8} {resource.kind:<7} {resource.name}"
        line += f"  ({', '.join(resource.keys)})" if resource.keys else ""
        if resource.error:
            line += f": {resource.error}"
        print(line, file=out)


def cmd_env(args, out, ask_input=input) -> int:
    from debussy.provider import resources

    found = resources.environment_resources(_environment_for_env_command(args, out))
    for resource in found:
        resource.check()
    _print_resources(found, out)
    missing = [r for r in found if r.state == resources.MISSING]
    unknown = [r for r in found if r.state == resources.UNKNOWN]
    if args.env_command == "check":
        if missing:
            them = "it" if len(missing) == 1 else "them"
            print(
                f"{len(missing)} missing: debussy env create creates {them}.", file=out
            )
        return EXIT_OK if not (missing or unknown) else EXIT_FAILED
    if not missing:
        print("Nothing to create.", file=out)
        return EXIT_OK if not unknown else EXIT_FAILED
    names = ", ".join(r.name for r in missing)
    if not args.yes:
        try:
            answer = ask_input(f"Create {names}? [y/N]: ").strip().lower()
        except EOFError:
            answer = ""
        if answer not in ("y", "yes"):
            print("Nothing created.", file=out)
            return EXIT_FAILED
    failed = 0
    for resource in missing:
        try:
            resource.create()
            print(f"  created  {resource.kind:<7} {resource.name}", file=out)
        except Exception as error:
            failed += 1
            print(
                f"  failed   {resource.kind:<7} {resource.name}: "
                f"{type(error).__name__}: {error}",
                file=out,
            )
    return EXIT_OK if not (failed or unknown) else EXIT_FAILED


COMMANDS = {
    "validate": cmd_validate,
    "plan": cmd_plan,
    "run": cmd_run,
    "init": cmd_init,
    "env": cmd_env,
}


def main(argv: Sequence[str] | None = None, out=None) -> int:
    out = out or sys.stdout
    parser = make_parser()
    args = parser.parse_args(argv)
    if args.command is None:  # plain `debussy`: the commands
        parser.print_help(out)
        return EXIT_OK
    root = (
        getattr(args, "root", None)
        or os.environ.get("DEBUSSY__DAGS_FOLDER")
        or os.getcwd()
    )
    os.environ["DEBUSSY__DAGS_FOLDER"] = str(Path(root).resolve())
    try:
        return COMMANDS[args.command](args, out)
    except (CliError, FileNotFoundError, ValueError, ImportError) as error:
        print(f"debussy: error: {error}", file=sys.stderr)
        return EXIT_USAGE


def entry_point() -> None:  # pragma: no cover - console script
    sys.exit(main())


__all__: list[str] = ["main", "make_parser", "build_plan", "render_plan"]
