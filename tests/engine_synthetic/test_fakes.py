"""The realistic values, made with Faker."""

import builtins
import datetime as dt

import pytest

from debussy.engine.synthetic import fakes

TODAY = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)


@pytest.fixture
def faker():
    return pytest.importorskip("faker")


def _pool(provider: str, args=None, seed: int = 1, today=TODAY, locale="en_US"):
    return fakes.pool(provider, args or {}, seed, locale, today, "Column x", size=50)


def test_a_seed_gives_the_same_values(faker):
    assert _pool("name") == _pool("name")
    assert _pool("name") != _pool("name", seed=2)


def test_the_locale(faker):
    assert _pool("name") != _pool("name", locale="pt_BR")


@pytest.mark.parametrize(
    ("provider", "args"),
    [
        ("date_of_birth", {"minimum_age": 18, "maximum_age": 30}),
        ("date_this_year", {}),
        ("date_time_between", {"start_date": "-1y", "end_date": "now"}),
        ("past_date", {}),
    ],
)
def test_the_dates_count_from_today(faker, provider, args):
    found = _pool(provider, args)
    assert found == _pool(provider, args)
    limit = TODAY.replace(tzinfo=None)
    assert all(dt.datetime(v.year, v.month, v.day) <= limit for v in found)
    later = _pool(provider, args, today=TODAY.replace(year=2020))
    assert max(later) < max(found)


def test_faker_has_its_own_time_back(faker):
    from faker.providers import date_time

    with pytest.raises(ValueError, match="Column x: the Faker provider .* failed"):
        _pool("date_between", {"start_date": "nonsense"})
    assert date_time.datetime is dt.datetime
    assert date_time.dtdate is dt.date


@pytest.mark.parametrize("name", ["no_such_provider", "seed_instance"])
def test_an_unknown_provider(faker, name):
    with pytest.raises(ValueError, match=f"Column x: Faker has no provider '{name}'"):
        fakes.check("en_US", [("email", "Column e"), (name, "Column x")])


def test_an_unknown_locale(faker):
    with pytest.raises(ValueError, match="no locale 'xx_XX'"):
        fakes.check("xx_XX", [])


def test_without_faker_the_error_names_the_extra(monkeypatch):
    real = builtins.__import__

    def without_faker(name, *args, **kwargs):
        if name == "faker":
            raise ModuleNotFoundError("No module named 'faker'", name="faker")
        return real(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", without_faker)
    with pytest.raises(
        ModuleNotFoundError, match=r'pip install "debussy\[synthetic\]"'
    ):
        _pool("name")
