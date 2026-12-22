"""Choosing a database driver with a fallback (``debussy.provider.connections.drivers``),
and the Actian drivers that use it."""

import logging
import sys
import types

import pytest

from debussy.provider.connections.drivers import Driver, DriverUnavailable, connect
from debussy.provider.platform.actian import connection as actian


def ok(settings):
    return None


def missing(reason):
    def available(settings):
        raise DriverUnavailable(reason)

    return available


def opens(name, calls):
    def connect(settings, database):
        calls.append((name, database))
        return name

    return connect


def test_the_named_driver_is_used_without_checks(caplog):
    calls = []
    drivers = (
        Driver("odbc", missing("no odbc"), opens("odbc", calls)),
        Driver("jdbc", missing("no java"), opens("jdbc", calls)),
    )
    caplog.set_level(logging.INFO, "debussy.provider.connections.drivers")
    assert connect("Db", drivers, {"driver": "JDBC"}, "d") == "jdbc"
    assert calls == [("jdbc", "d")]
    assert "using the jdbc driver" in caplog.text
    with pytest.raises(ValueError, match=r"unknown driver 'x'.*\['odbc', 'jdbc'\]"):
        connect("Db", drivers, {"driver": "x"})


def test_without_a_named_driver_the_first_available_one_wins(caplog):
    calls = []
    drivers = (
        Driver("odbc", missing("pyodbc does not load"), opens("odbc", calls)),
        Driver("jdbc", ok, opens("jdbc", calls)),
    )
    caplog.set_level(logging.INFO, "debussy.provider.connections.drivers")
    assert connect("Db", drivers, {}, "d") == "jdbc"
    assert calls == [("jdbc", "d")]
    assert "odbc driver is not available (pyodbc does not load)" in caplog.text
    assert "using the jdbc driver" in caplog.text


def test_a_driver_that_fails_to_load_when_connecting_falls_back():
    def broken(settings, database):
        raise DriverUnavailable("Can't open lib")

    calls = []
    drivers = (Driver("odbc", ok, broken), Driver("jdbc", ok, opens("jdbc", calls)))
    assert connect("Db", drivers, {}) == "jdbc"


def test_connection_errors_do_not_fall_back():
    def refused(settings, database):
        raise RuntimeError("wrong password")

    calls = []
    drivers = (Driver("odbc", ok, refused), Driver("jdbc", ok, opens("jdbc", calls)))
    with pytest.raises(RuntimeError, match="wrong password"):
        connect("Db", drivers, {})
    assert calls == []


def test_no_driver_available_lists_the_reasons():
    drivers = (
        Driver("odbc", missing("no pyodbc"), opens("odbc", [])),
        Driver("jdbc", missing("no java"), opens("jdbc", [])),
    )
    with pytest.raises(DriverUnavailable) as error:
        connect("Db", drivers, {})
    message = str(error.value)
    assert "Db connection: no driver is available" in message
    assert "odbc: no pyodbc; jdbc: no java" in message
    assert "\"driver\" (['odbc', 'jdbc'])" in message


class FakeOdbcError(Exception):
    pass


def fake_pyodbc(monkeypatch, drivers, error=None):
    module = types.SimpleNamespace(
        Error=FakeOdbcError,
        drivers=lambda: drivers,
        connect=lambda string, autocommit: (
            (_ for _ in ()).throw(error) if error else "odbc connection"
        ),
    )
    monkeypatch.setitem(sys.modules, "pyodbc", module)


def test_actian_odbc_needs_its_driver_registered(monkeypatch):
    fake_pyodbc(monkeypatch, ["PostgreSQL"])
    with pytest.raises(DriverUnavailable, match="no ODBC driver named 'Ingres'"):
        actian._odbc_available({})
    actian._odbc_available({"odbc_driver": "/opt/actian/lib/libiiodbcdriver.1.so"})
    fake_pyodbc(monkeypatch, ["Ingres"])
    actian._odbc_available({})


def test_actian_odbc_without_pyodbc(monkeypatch):
    monkeypatch.setitem(sys.modules, "pyodbc", None)
    with pytest.raises(DriverUnavailable, match=r"debussy\[actian\]"):
        actian._odbc_available({})


def test_actian_odbc_that_does_not_load_falls_back(monkeypatch):
    fake_pyodbc(
        monkeypatch,
        ["Ingres"],
        FakeOdbcError("01000", "[unixODBC][Driver Manager]Can't open lib 'Ingres'"),
    )
    monkeypatch.setattr(actian, "_jdbc_available", ok)
    monkeypatch.setattr(actian, "_jdbc_connect", lambda settings, db: "jdbc connection")
    monkeypatch.setattr(
        actian,
        "DRIVERS",
        (
            Driver("odbc", actian._odbc_available, actian._odbc_connect),
            Driver("jdbc", actian._jdbc_available, actian._jdbc_connect),
        ),
    )
    settings = {"host": "h", "database": "d"}
    assert actian.connect(settings) == "jdbc connection"


def test_actian_odbc_login_errors_surface(monkeypatch):
    fake_pyodbc(monkeypatch, ["Ingres"], FakeOdbcError("28000", "login failed"))
    with pytest.raises(FakeOdbcError, match="login failed"):
        actian._odbc_connect({"host": "h", "database": "d"}, None)


def test_actian_jdbc_without_java(monkeypatch):
    def no_jvm():
        raise RuntimeError("No JVM shared library file (libjvm.so) found")

    module = types.SimpleNamespace(isJVMStarted=lambda: False, getDefaultJVMPath=no_jvm)
    monkeypatch.setitem(sys.modules, "jpype", module)
    with pytest.raises(DriverUnavailable, match="no Java runtime found"):
        actian._jdbc_available({})
    monkeypatch.setitem(sys.modules, "jpype", None)
    with pytest.raises(DriverUnavailable, match=r"debussy\[actian-jdbc\]"):
        actian._jdbc_available({})


def test_actian_driver_order():
    assert [driver.name for driver in actian.DRIVERS] == ["odbc", "jdbc"]
    assert actian.driver_of({}) is None
    assert actian.driver_of({"driver": "jdbc"}) == "jdbc"


def test_actian_jdbc_starts_the_jvm_in_utc(monkeypatch):
    # JDBC returns a TIMESTAMP WITH TIME ZONE in the JVM's time zone.
    calls = []
    dbapi2 = types.SimpleNamespace(connect=lambda url, **options: url)
    module = types.SimpleNamespace(
        isJVMStarted=lambda: False,
        startJVM=lambda *args, **options: calls.append((args, options)),
        dbapi2=dbapi2,
    )
    monkeypatch.setitem(sys.modules, "jpype", module)
    monkeypatch.setitem(sys.modules, "jpype.dbapi2", dbapi2)
    settings = {"host": "h", "database": "d", "jar": "/jars/iijdbc.jar"}
    assert actian._jdbc_connect(settings, None) == "jdbc:ingres://h:27839/d"
    assert calls == [(("-Duser.timezone=UTC",), {"classpath": ["/jars/iijdbc.jar"]})]
