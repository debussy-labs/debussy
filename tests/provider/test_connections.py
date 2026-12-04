"""Connection settings from secrets, Airflow or DEBUSSY__CONNECTION__<ID>:
debussy.provider.connections."""

import json

import pytest

from debussy.provider import connections


def test_a_secret_uri_is_read_as_a_secret(monkeypatch, tmp_path):
    monkeypatch.setenv("DEST_SECRET", json.dumps({"url": "sqlite:///x.db"}))
    assert connections.resolve_connection("env:DEST_SECRET") == {
        "url": "sqlite:///x.db"
    }
    path = tmp_path / "dest.json"
    path.write_text(json.dumps({"type": "mysql", "host": "db"}))
    assert connections.resolve_connection(f"file:{path}") == {
        "type": "mysql",
        "host": "db",
    }


def test_a_connection_id_reads_its_variable_outside_airflow(monkeypatch):
    monkeypatch.setenv(
        "DEBUSSY__CONNECTION__MYSQL_DEV", json.dumps({"type": "mysql", "port": 3306})
    )
    assert connections.variable_name("mysql-dev") == "DEBUSSY__CONNECTION__MYSQL_DEV"
    assert connections.resolve_connection("mysql_dev") == {
        "type": "mysql",
        "port": 3306,
    }


@pytest.mark.parametrize(
    ("value", "message"),
    [(None, "export DEBUSSY__CONNECTION__NOPE"), ("[1]", "must be a JSON object")],
)
def test_a_missing_or_invalid_variable_names_the_variable(monkeypatch, value, message):
    if value is None:
        monkeypatch.delenv("DEBUSSY__CONNECTION__NOPE", raising=False)
    else:
        monkeypatch.setenv("DEBUSSY__CONNECTION__NOPE", value)
    with pytest.raises(ValueError, match=message):
        connections.resolve_connection("nope")


def test_no_connection_is_an_error():
    with pytest.raises(ValueError, match="No connection"):
        connections.resolve_connection("")
