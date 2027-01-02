"""``debussy connection``: the connections saved on this machine."""

import getpass
import json
import os

from debussy.application.connections import (
    SETTINGS,
    known_connections,
    read_settings,
    remove_connection,
    save_connection,
    try_connection,
)
from debussy.application.errors import USER_ERRORS
from debussy.connections import (
    resolve_connection,
    saved,
    saved_name,
    variable_name,
)
from debussy.interface.cli.errors import (
    EXIT_FAILED,
    EXIT_OK,
    CliError,
    message,
    warn,
)
from debussy.interface.cli.questions import Questions
from debussy.routing import rdbms


def add_parser(commands) -> None:
    connection = commands.add_parser(
        "connection",
        help="save a connection on this machine, its password in the vault of the "
        "system, or list, test and remove the saved ones",
    )
    actions = connection.add_subparsers(
        dest="connection_command", required=True, metavar="ACTION"
    )
    add = actions.add_parser(
        "add",
        help="save a connection, asking for what you do not give",
        description="Save a connection on this machine, for every project and for the "
        "desktop app. It asks for what you do not give. The password goes to the vault "
        "of the system, and has no option, since the shell keeps what you type. The "
        "variable DEBUSSY__CONNECTION__<ID> still wins over a saved connection.",
    )
    add.add_argument("name", help="the id that the pipelines give it, such as shop_db")
    add.add_argument("--type", help="the database, such as mysql or sqlite")
    for key in SETTINGS:
        if key != "password":
            add.add_argument(f"--{key}", metavar="VALUE")
    add.add_argument(
        "--ask",
        metavar="KEY",
        action="append",
        default=[],
        help="ask for another setting too, such as driver or read_only, and keep it in "
        "the vault (repeatable)",
    )
    add.add_argument(
        "--force", action="store_true", help="replace the saved one with this name"
    )
    actions.add_parser(
        "list",
        help="the connections that a run on this machine finds, without secrets",
    )
    for name, text in (
        ("test", "connect to the database: 0 when it answers, 1 when it does not"),
        ("remove", "remove a saved connection, from the vault too"),
    ):
        action = actions.add_parser(name, help=text, description=text)
        action.add_argument("name", help="the id of the connection")


def _value(text: str) -> object:
    """A number, or true and false, as the connection's JSON has them, else the text."""
    try:
        return json.loads(text)
    except ValueError:
        return text


def _ask_settings(args, questions: Questions, ask_secret) -> dict:
    given = {key: getattr(args, key, None) for key in SETTINGS}

    def ask(key: str, default: str = "") -> None:
        if given[key] is None:
            given[key] = questions.answer(key.capitalize(), default)

    def hidden(text: str) -> str:
        try:
            return ask_secret(f"{text} (it does not show): ")
        except EOFError:
            return ""

    kind = args.type or questions.answer("Type", "", tuple(rdbms.registered()))
    if not kind:
        raise CliError("Type: give it with --type")
    entry = rdbms.find(kind)
    if getattr(entry, "IS_FILE", False):
        ask("path")
    else:
        ask("host", "localhost")
        ask("port", str(getattr(entry, "PORT", "")))
        ask("user")
        given["password"] = hidden("Password")
        ask("database")
    others = {key: _value(hidden(key)) for key in args.ask}
    texts = {key: value for key, value in given.items() if value}
    return {**read_settings({"type": kind, **texts}), **others}


def _add(args, out, ask_input, ask_secret) -> int:
    # Before the questions, so that nobody answers them for nothing.
    if reason := saved.no_vault():
        raise CliError(
            f"Nothing can be saved here. {reason}. You can set the variable "
            f"{variable_name(args.name)} instead"
        )
    if saved_name(args.name) in saved.saved() and not args.force:
        raise CliError(
            f"The connection {args.name} is saved already: pass --force to replace it"
        )
    settings = _ask_settings(args, Questions(ask_input, out=out), ask_secret)
    save_connection(args.name, settings)
    print(f"saved    {args.name}", file=out)
    if variable_name(args.name) in os.environ:
        warn(f"{variable_name(args.name)} is set, and wins over the saved connection")
    return EXIT_OK


def _list(out) -> int:
    found = known_connections()
    if not found:
        print("No connections. debussy connection add saves one", file=out)
        return EXIT_OK
    rows = []
    for one in found:
        where = one.variable or "saved"
        if one.variable and one.is_saved:
            where += " (wins over the saved one)"
        rows.append((one.name, str(one.settings.get("type", "")), one.address, where))
    widths = [max(len(row[column]) for row in rows) for column in range(3)]
    for *cells, where in rows:
        padded = [cell.ljust(width) for cell, width in zip(cells, widths, strict=True)]
        print("  ".join([*padded, where]), file=out)
    return EXIT_OK


def _test(name: str, out) -> int:
    settings = resolve_connection(name)
    try:
        tables = try_connection(name, settings)
    except USER_ERRORS as error:
        warn(f"{name}: {message(error)}")
        return EXIT_FAILED
    print(f"ok       {name} (tables: {tables})", file=out)
    return EXIT_OK


def cmd_connection(args, out, ask_input=input, ask_secret=getpass.getpass) -> int:
    match args.connection_command:
        case "add":
            return _add(args, out, ask_input, ask_secret)
        case "list":
            return _list(out)
        case "test":
            return _test(args.name, out)
    remove_connection(args.name)
    print(f"removed  {args.name}", file=out)
    return EXIT_OK
