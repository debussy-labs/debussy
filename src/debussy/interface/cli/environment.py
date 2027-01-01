"""``debussy init`` and ``debussy env``."""

from pathlib import Path

from debussy.application.environment import (
    check_can_write,
    check_environment,
    create_missing,
    new_environment,
    project_environment_file,
    write_environment,
)
from debussy.interface.cli.errors import EXIT_FAILED, EXIT_OK
from debussy.interface.cli.output import print_json
from debussy.interface.cli.questions import Questions


def cmd_init(args, out, ask_input=input) -> int:
    path = Path(args.file)
    check_can_write(path, args.force)
    questions = Questions(ask_input, args.no_input)
    write_environment(path, new_environment(dict(args.values), questions.ask))
    print(
        f"Wrote {path}. Check it, then: debussy validate <pipeline> --env {path}",
        file=out,
    )
    return EXIT_OK


def _print_resources(found, out) -> None:
    for resource in found:
        line = f"  {resource.state:<8} {resource.kind:<7} {resource.name}"
        line += f"  ({', '.join(resource.keys)})" if resource.keys else ""
        if resource.error:
            line += f": {resource.error}"
        print(line, file=out)


def _confirmed(question: str, ask_input) -> bool:
    try:
        return ask_input(f"{question} [y/N]: ").strip().lower() in ("y", "yes")
    except EOFError:
        return False


def cmd_env(args, out, ask_input=input) -> int:
    path = project_environment_file(args.env)
    if args.env_command == "check" and args.json:
        checked = check_environment(path)
        print_json(checked.to_dict(), out)
        return EXIT_OK if checked.ok else EXIT_FAILED
    checked = check_environment(path)
    print(f"Environment: {checked.name} ({path})", file=out)
    _print_resources(checked.resources, out)
    missing = checked.missing
    if args.env_command == "check":
        if missing:
            them = "it" if len(missing) == 1 else "them"
            print(
                f"{len(missing)} missing: debussy env create creates {them}.", file=out
            )
        return EXIT_OK if checked.ok else EXIT_FAILED
    if not missing:
        print("Nothing to create.", file=out)
        return EXIT_OK if checked.ok else EXIT_FAILED
    names = ", ".join(resource.name for resource in missing)
    if not (args.yes or _confirmed(f"Create {names}?", ask_input)):
        print("Nothing created.", file=out)
        return EXIT_FAILED
    code = EXIT_FAILED if checked.unknown else EXIT_OK
    for resource, error in create_missing(checked):
        if error is None:
            print(f"  created  {resource.kind:<7} {resource.name}", file=out)
        else:
            code = EXIT_FAILED
            print(f"  failed   {resource.kind:<7} {resource.name}: {error}", file=out)
    return code
