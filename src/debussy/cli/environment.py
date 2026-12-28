"""``debussy init`` and ``debussy env``, and how the CLI finds the environment file."""

import os
from pathlib import Path

from debussy.cli.errors import EXIT_FAILED, EXIT_OK, CliError
from debussy.cli.output import print_json
from debussy.cli.questions import Questions
from debussy.core.config.environment import ConfigEnvironment, scaffold
from debussy.core.local import (
    ENVIRONMENT_FILE_NAMES,
    ENVIRONMENT_FILE_VARIABLE,
    nearest_environment_file,
)


def find_environment_file(pipeline_file: Path) -> Path | None:
    """The nearest ``environment.yaml`` in the pipeline's folder or a parent.

    It stops at the current directory when the pipeline is under it.
    """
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


def environment_file_given(explicit: str | None) -> Path | None:
    """``--env``, else ``$DEBUSSY_ENVIRONMENT_FILE``, else ``None``."""
    value = explicit or os.environ.get(ENVIRONMENT_FILE_VARIABLE)
    return Path(value).expanduser() if value else None


def pipeline_environment_file(path: Path, explicit: str | None) -> Path:
    """The environment file of the pipeline file ``path``."""
    if not path.is_file():
        raise CliError(f"No such file: {path}")
    found = (
        environment_file_given(explicit)
        or find_environment_file(path)
        or nearest_environment_file(Path.cwd())  # the project's, from a folder in it
    )
    if found is None:
        raise CliError(
            f"No environment.yaml found next to {path} or in its parent "
            f"folders; pass --env or set {ENVIRONMENT_FILE_VARIABLE}"
        )
    return found


def new_environment(
    given: dict[str, str], questions: Questions, extra: tuple[str, ...] = ()
) -> dict:
    """The environment of the answers to the questions of ``debussy init``.

    The ``given`` answers are not asked. ``extra`` are the keys of the command's own
    questions, for the message about an unknown one.
    """
    keys = [*dict.fromkeys(q.key for q in scaffold.questions()), *extra]
    unknown = sorted(set(given) - set(keys))
    if unknown:
        raise CliError(
            f"There is no question {', '.join(unknown)}: the keys are {', '.join(keys)}"
        )

    def ask(question, default):
        return questions.answer(question.text, default, question.choices)

    environment = scaffold.build_environment(scaffold.ask_all(ask, given))
    # Write only an environment that loads.
    ConfigEnvironment.load_from_dict(environment, source="The environment")
    return environment


def cmd_init(args, out, ask_input=input) -> int:
    path = Path(args.file)
    if path.exists() and not args.force:
        raise CliError(f"{path} exists: pass --force to overwrite it")
    environment = new_environment(
        dict(args.values), Questions(ask_input, args.no_input)
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(scaffold.render_environment(environment))
    ConfigEnvironment.load_from_file(str(path))
    print(
        f"Wrote {path}. Check it, then: debussy validate <pipeline> --env {path}",
        file=out,
    )
    return EXIT_OK


def _environment_file(args) -> Path:
    path = environment_file_given(args.env) or nearest_environment_file(Path.cwd())
    if path is None:
        raise CliError(
            "No environment.yaml in this folder or its parents; pass --env or "
            f"set {ENVIRONMENT_FILE_VARIABLE}"
        )
    return path.resolve()


def _print_resources(found, out) -> None:
    for resource in found:
        line = f"  {resource.state:<8} {resource.kind:<7} {resource.name}"
        line += f"  ({', '.join(resource.keys)})" if resource.keys else ""
        if resource.error:
            line += f": {resource.error}"
        print(line, file=out)


def _resources_json(path: Path, found, ok: bool) -> dict:
    return {
        "ok": ok,
        "environment": str(path),
        "resources": [
            {
                "state": resource.state,
                "kind": resource.kind,
                "name": resource.name,
                "keys": resource.keys,
                "error": resource.error,
            }
            for resource in found
        ],
    }


def cmd_env(args, out, ask_input=input) -> int:
    from debussy.routing import resources

    path = _environment_file(args)
    as_json = args.env_command == "check" and args.json
    if not as_json:
        print(f"Environment: {path}", file=out)
    found = resources.environment_resources(ConfigEnvironment.load_from_file(str(path)))
    for resource in found:
        resource.check()
    if as_json:
        ok = all(resource.state == resources.OK for resource in found)
        print_json(_resources_json(path, found, ok), out)
        return EXIT_OK if ok else EXIT_FAILED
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
        if resource.create is None:
            failed += 1
            print(
                f"  failed   {resource.kind:<7} {resource.name}: "
                "Debussy cannot create it, create it yourself",
                file=out,
            )
            continue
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
