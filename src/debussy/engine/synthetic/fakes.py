"""Realistic values, such as names and e-mails, made with Faker.

Faker makes one value at a time, slowly, and in a sequence of its own. So a column draws
from a pool of ``POOL_SIZE`` values, made once per task from the column's seed. Another
version of Faker may give another pool.
"""

import datetime as dt
import threading
from collections.abc import Generator, Iterable
from contextlib import contextmanager
from functools import cache
from typing import Any

from debussy.engine.synthetic import draws

#: How many values a column draws from.
POOL_SIZE = 10_000
DEFAULT_LOCALE = "en_US"

_LOCK = threading.Lock()


def _faker(locale: str):
    try:
        from faker import Faker
    except ModuleNotFoundError as error:
        raise ModuleNotFoundError(
            f"No module named {error.name!r}, which the generator faker needs: "
            'pip install "debussy[synthetic]"',
            name=error.name,
        ) from None
    try:
        return Faker(locale)
    except AttributeError:
        raise ValueError(f"Faker has no locale {locale!r}, such as en_US") from None


def check(locale: str, providers: Iterable[tuple[str, str]]) -> None:
    """Check the ``locale``, and that Faker has each of ``providers``.

    Each one is a provider and where it is, for the error.
    """
    fake = _faker(locale)
    for provider, where in providers:
        _provider(fake, provider, where)


def _provider(fake, name: str, where: str):
    # Not getattr(fake, name): it also finds the methods of Faker itself.
    for provider in fake.factories[0].providers:
        found = getattr(provider, name, None)
        if callable(found):
            return found
    raise ValueError(f"{where}: Faker has no provider {name!r}")


def pool(
    provider: str,
    args: dict,
    seed: int,
    locale: str,
    today: dt.datetime,
    where: str,
    size: int = POOL_SIZE,
) -> list:
    """``size`` values of ``provider``, always the same for a ``seed``.

    A provider that counts from the current time, such as ``date_of_birth``, counts from
    ``today``. ``where`` starts the message of an error.
    """
    fake = _faker(locale)
    fake.seed_instance(seed)
    make = _provider(fake, provider, where)
    with _LOCK, _today(today):
        try:
            return [make(**args) for _ in range(size)]
        except Exception as error:
            raise ValueError(
                f"{where}: the Faker provider {provider} failed: {error}"
            ) from error


@contextmanager
def _today(today: dt.datetime) -> Generator[None]:
    """Make ``today`` the current time of Faker's dates, which have no setting for it."""
    from faker.providers import date_time

    names = {
        "datetime": _stopped(dt.datetime, today),
        "dtdate": _stopped(dt.date, today),
    }
    kept = {
        name: getattr(date_time, name) for name in names if hasattr(date_time, name)
    }
    try:
        for name in kept:
            setattr(date_time, name, names[name])
        yield
    finally:
        for name, value in kept.items():
            setattr(date_time, name, value)


@cache
def _stopped(kind: Any, today: dt.datetime) -> type:
    """``dt.date`` or ``dt.datetime``, whose current time is ``today``.

    ``kind`` is ``Any`` because a type checker cannot follow a base class that is a
    parameter.
    """

    class AnyOf(type):
        def __instancecheck__(cls, value) -> bool:
            return isinstance(value, kind)

    class Stopped(kind, metaclass=AnyOf):
        @classmethod
        def now(cls, tz=None):
            return today.astimezone(tz) if tz else today.replace(tzinfo=None)

        utcnow = now

        @classmethod
        def today(cls):
            return today.replace(tzinfo=None) if kind is dt.datetime else today.date()

    return Stopped


def seed(pipeline_seed: int, table: str, column: str) -> int:
    """The seed of the pool of a column."""
    return draws.seed_of(pipeline_seed, table, column, "pool")
