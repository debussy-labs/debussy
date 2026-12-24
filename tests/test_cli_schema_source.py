"""How the CLI opens a source database, and what its errors show."""

import re
from types import SimpleNamespace

import pytest

from debussy.cli.errors import CliError
from debussy.cli.schema import source as cli_source
from debussy.cli.schema.source import open_source, source_entry
from debussy.core.contracts.types import NativeColumn

SETTINGS = {"host": "db.internal", "user": "someuser", "password": "somepassword"}


class Connection:
    closed = False

    def close(self):
        self.closed = True


@pytest.fixture
def own(monkeypatch):
    """A database that opens its own connection, as Ingres does."""
    connection = Connection()
    entry = SimpleNamespace(
        open_source=lambda settings, database: connection,
        tables=lambda connection, schema: ["orders"],
        describe=lambda connection, query: [NativeColumn("id", "integer")],
        quote=lambda connection, name: f'"{name}"',
        connection=connection,
    )
    monkeypatch.setattr(cli_source.rdbms, "find", lambda source_type: entry)
    return entry


def test_an_unknown_database_lists_the_known_ones():
    with pytest.raises(CliError, match=r"No database 'oracle': .*mysql.*sqlite"):
        source_entry("oracle")


def test_a_database_that_opens_its_own_connection(own):
    with open_source("ingres", SETTINGS, "shop") as source:
        assert source.tables() == ["orders"]
        assert source.describe("SELECT id FROM orders;", "orders") == [
            NativeColumn("id", "integer")
        ]
        assert source.quote("id") == '"id"'
        assert not own.connection.closed
    assert own.connection.closed


def test_its_connection_is_closed_after_an_error(own):
    def denied(connection, schema):
        raise RuntimeError("someuser has no right")

    own.tables = denied
    message = re.escape("Cannot list the tables: RuntimeError: *** has no right")
    with (
        pytest.raises(CliError, match=message),
        open_source("ingres", SETTINGS, "shop") as source,
    ):
        source.tables()
    assert own.connection.closed


def test_a_refused_connection_shows_nothing_of_it(own):
    def refused(settings, database):
        raise RuntimeError(
            "login someuser/somepassword\n at db.internal (10.1.2.3) refused"
        )

    own.open_source = refused
    with (
        pytest.raises(CliError) as error,
        open_source("ingres", SETTINGS, "shop"),
    ):
        pass
    assert str(error.value) == (
        "Cannot connect to the source: RuntimeError: login ***/*** at *** (***) refused"
    )


@pytest.mark.parametrize("opens_its_own", [True, False])
def test_a_missing_driver_is_named(own, monkeypatch, opens_its_own):
    def missing(*args):
        raise ModuleNotFoundError("No module named 'somedriver'", name="somedriver")

    if opens_its_own:
        own.open_source = missing
    else:
        del own.open_source
        monkeypatch.setattr("sqlalchemy.create_engine", missing)
        monkeypatch.setattr(
            cli_source,
            "connection_url",
            lambda *args: SimpleNamespace(host="h", username="u", password="p"),
        )
    with (
        pytest.raises(CliError, match="somedriver"),
        open_source("ingres", SETTINGS, "shop"),
    ):
        pass


def test_a_query_with_two_columns_of_one_name(own):
    own.describe = lambda connection, query: [
        NativeColumn("id", "integer"),
        NativeColumn("ID", "integer"),
    ]
    with (
        pytest.raises(CliError, match="orders: more than one column is named id"),
        open_source("ingres", SETTINGS, "shop") as source,
    ):
        source.describe("SELECT a.id, b.ID FROM a, b", "orders")
