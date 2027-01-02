"""The connections saved on the machine, and the ``debussy connection`` command."""

import json
import sqlite3
import sys
from pathlib import Path

import pytest

from debussy.application import connections
from debussy.application.errors import ApplicationError
from debussy.application.new.dialog import unset_connection
from debussy.connections import resolve_connection, saved
from debussy.interface.cli import main, make_parser
from debussy.interface.cli.connection import cmd_connection

SHOP = {
    "type": "mysql",
    "host": "db",
    "port": 3306,
    "user": "app",
    "password": "pa55",
    "database": "shop",
    "ssl": True,
}


def test_the_file_has_no_secret(vault):
    connections.save_connection("Shop-DB", SHOP)
    text = saved.connections_file().read_text(encoding="utf-8")
    assert json.loads(text) == {
        "shop_db": {
            "settings": {
                "type": "mysql",
                "host": "db",
                "port": 3306,
                "user": "app",
                "database": "shop",
            },
            "vault": True,
        }
    }
    assert json.loads(vault.kept["debussy", "shop_db"]) == {
        "password": "pa55",
        "ssl": True,
    }


def test_a_run_finds_it_and_the_variable_wins(vault, monkeypatch):
    connections.save_connection("shop_db", SHOP)
    assert resolve_connection("shop-db") == SHOP
    assert unset_connection("shop_db", "{}") is None
    monkeypatch.setenv("DEBUSSY__CONNECTION__SHOP_DB", '{"host": "other"}')
    assert resolve_connection("shop-db") == {"host": "other"}


def test_a_connection_that_is_nowhere(vault):
    with pytest.raises(ValueError, match="debussy connection add"):
        resolve_connection("shop_db")
    with pytest.raises(ApplicationError, match="No connection shop_db is saved"):
        connections.remove_connection("shop_db")


def test_saving_again_without_a_secret_empties_the_vault(vault, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    connections.save_connection("shop_db", SHOP)
    connections.save_connection("shop_db", {"type": "sqlite", "path": "shop.db"})
    assert vault.kept == {}
    # Another folder would not find a relative path.
    assert resolve_connection("shop_db")["path"] == str(Path.cwd() / "shop.db")
    connections.remove_connection("shop_db")
    assert saved.saved() == {}


def test_remove_takes_the_password_from_the_vault(vault):
    connections.save_connection("shop_db", SHOP)
    connections.remove_connection("shop_db")
    assert (vault.kept, saved.saved()) == ({}, {})


def test_what_an_interface_does_not_show_comes_from_the_vault(vault):
    connections.save_connection("shop_db", SHOP)
    shown = {"type": "mysql", "host": "new"}
    assert connections.with_saved_secrets("shop_db", shown) == {
        **shown,
        "password": "pa55",
        "ssl": True,
    }
    other = {"type": "postgresql"}  # it is another database: not its password
    assert connections.with_saved_secrets("shop_db", other) == other


def test_without_a_vault_nothing_is_saved():
    pytest.importorskip("keyring")
    with pytest.raises(ApplicationError, match="no vault.*DEBUSSY__CONNECTION__SHOP"):
        connections.save_connection("shop", SHOP)
    assert saved.saved() == {}


def test_without_keyring(monkeypatch):
    monkeypatch.setitem(sys.modules, "keyring", None)
    assert 'pip install "debussy[vault]"' in saved.no_vault()


def test_a_vault_that_fails(vault, monkeypatch):
    connections.save_connection("shop_db", SHOP)

    def refuse(*_):
        raise RuntimeError("the user said no")

    monkeypatch.setattr(vault, "set_password", refuse)
    with pytest.raises(ApplicationError, match="did not keep the password of shop_db"):
        connections.save_connection("shop_db", SHOP)
    monkeypatch.setattr(vault, "get_password", refuse)
    with pytest.raises(ValueError, match="did not give the password of shop_db"):
        resolve_connection("shop_db")
    with pytest.raises(ValueError, match="did not remove the password of shop_db"):
        connections.remove_connection("shop_db")
    assert "shop_db" in saved.saved()


def test_a_vault_that_lost_the_password(vault):
    connections.save_connection("shop_db", SHOP)
    vault.kept.clear()
    with pytest.raises(ValueError, match="save the connection again"):
        resolve_connection("shop_db")
    connections.remove_connection("shop_db")
    assert saved.saved() == {}


def test_a_file_that_is_wrong(vault):
    path = saved.connections_file()
    path.parent.mkdir(parents=True)
    for text in ("{", "[]"):
        path.write_text(text, encoding="utf-8")
        with pytest.raises(ValueError, match="is not a JSON object"):
            resolve_connection("shop_db")


@pytest.mark.parametrize(
    ("system", "windows", "variables", "folder"),
    [
        ("linux", False, {}, "home/.config/debussy"),
        ("linux", False, {"XDG_CONFIG_HOME": "xdg"}, "xdg/debussy"),
        ("darwin", False, {}, "home/Library/Application Support/debussy"),
        ("win32", True, {}, "home/AppData/Roaming/debussy"),
        ("win32", True, {"APPDATA": "data"}, "data/debussy"),
    ],
)
def test_the_folder_of_each_system(monkeypatch, system, windows, variables, folder):
    for name in (saved.CONFIG_HOME_VARIABLE, "XDG_CONFIG_HOME", "APPDATA"):
        monkeypatch.delenv(name, raising=False)
    for name, value in variables.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(saved.sys, "platform", system)
    monkeypatch.setattr(saved, "WINDOWS", windows)
    monkeypatch.setattr(Path, "home", lambda: Path("home"))
    assert saved.config_home() == Path(folder)


# -- the command ----------------------------------------------------------
def add(out, *argv, answers=(), secrets=()):
    """``debussy connection add``, with who answers it, and what it asked."""
    asked, answers, secrets = [], iter(answers), iter(secrets)

    def ask(given):
        def answer(text):
            asked.append(text)
            try:
                return next(given)
            except StopIteration:
                raise EOFError from None

        return answer

    args = make_parser().parse_args(["connection", "add", *argv])
    code = cmd_connection(args, out, ask(answers), ask(secrets))
    return code, asked


def test_add_asks_for_what_is_missing(vault, tmp_path):
    with (tmp_path / "out").open("w") as out:
        code, asked = add(
            out,
            *("shop_db", "--type", "mysql", "--user", "app", "--ask", "ssl"),
            answers=["db", "", "shop"],
            secrets=["pa55", "true"],
        )
    assert code == 0
    assert asked == [
        "Host [localhost]: ",
        "Port [3306]: ",
        "Password (it does not show): ",
        "Database: ",
        "ssl (it does not show): ",
    ]
    assert resolve_connection("shop_db") == SHOP


def test_add_a_file_and_try_it(vault, tmp_path, capsys):
    path = tmp_path / "shop.db"
    with sqlite3.connect(path) as database:
        database.execute("CREATE TABLE orders (id INTEGER)")
    database.close()
    code, asked = add(sys.stdout, "shop", answers=["sqlite", str(path)])
    assert code == 0
    assert asked[0].startswith("Type (")
    assert main(["connection", "test", "shop"]) == 0
    assert "ok       shop (tables: 1)" in capsys.readouterr().out


def test_add_refuses(vault, capsys, monkeypatch):
    with pytest.raises(ApplicationError, match="give it with --type"):
        add(sys.stdout, "shop_db")
    given = ("shop_db", "--type", "mysql", "--ask", "url")
    assert add(sys.stdout, *given)[0] == 0
    with pytest.raises(ApplicationError, match="--force"):
        add(sys.stdout, *given)
    monkeypatch.setenv("DEBUSSY__CONNECTION__SHOP_DB", "{}")
    assert add(sys.stdout, *given, "--force", secrets=["p", "mysql://u:p@h"])[0] == 0
    assert "wins over the saved" in capsys.readouterr().err
    assert json.loads(vault.kept["debussy", "shop_db"])["url"] == "mysql://u:p@h"


def test_add_without_a_vault_asks_nothing(capsys):
    assert main(["connection", "add", "shop_db"]) == 2
    assert "DEBUSSY__CONNECTION__SHOP_DB instead" in capsys.readouterr().err


def test_list_shows_no_secret(vault, capsys, monkeypatch):
    assert main(["connection", "list"]) == 0
    assert "No connections" in capsys.readouterr().out
    connections.save_connection("shop_db", SHOP)
    connections.save_connection("files", {"type": "sqlite", "path": "/a.db"})
    monkeypatch.setenv("DEBUSSY__CONNECTION__SHOP_DB", '{"url": "mysql://u:p@h"}')
    monkeypatch.setenv("DEBUSSY__CONNECTION__CRM", "{")
    monkeypatch.setenv("DEBUSSY__CONNECTION__LIST", "[]")
    assert main(["connection", "list"]) == 0
    out = capsys.readouterr().out
    assert "pa55" not in out
    assert "u:p" not in out
    lines = [line.split() for line in out.splitlines()]
    assert lines[0] == ["crm", "DEBUSSY__CONNECTION__CRM"]
    assert lines[1][0] == "files"
    assert lines[1][-1] == "saved"
    assert "(wins over the saved one)" in out
    monkeypatch.delenv("DEBUSSY__CONNECTION__SHOP_DB")
    main(["connection", "list"])
    assert "app@db:3306/shop" in capsys.readouterr().out


def test_a_connection_that_does_not_answer(vault, capsys, tmp_path):
    missing = str(tmp_path / "no" / "shop.db")
    connections.save_connection("shop", {"type": "sqlite", "path": missing})
    connections.save_connection("none", {"host": "h"})
    for name in ("shop", "none"):
        assert main(["connection", "test", name]) == 1
        assert f"warning: {name}: " in capsys.readouterr().err
    assert main(["connection", "test", "other"]) == 2


def test_remove_with_the_command(vault, capsys):
    connections.save_connection("shop_db", SHOP)
    assert main(["connection", "remove", "shop_db"]) == 0
    assert "removed  shop_db" in capsys.readouterr().out
    assert main(["connection", "remove", "shop_db"]) == 2
