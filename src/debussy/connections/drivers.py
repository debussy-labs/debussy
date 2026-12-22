"""Choosing a database driver among several, with a fallback.

Some databases can be reached through more than one in-process driver, and
each needs something outside Python: ODBC needs the database's ODBC driver
(a native library), JDBC needs Java. A database lists its drivers in order of
preference as :class:`Driver` entries; :func:`connect` then picks one:

* The connection names one (``"driver": "jdbc"``): that driver, and nothing
  else. Its errors surface as they are.
* It names none: the first driver whose ``available`` check passes, with a
  warning for each one skipped and the reason. A driver's ``connect`` may also
  raise :class:`DriverUnavailable` when the missing piece only shows when
  connecting (a native library that does not load); the next driver is then
  tried. Any other error, such as a wrong password or an unreachable host, is
  not a reason to try another driver, and surfaces at once.
* None is available: an error listing each driver with its reason.

The chosen driver is logged at INFO level, so a run says which one it used.

Ingres (``debussy.provider.platform.actian.connection``) uses it today; the database
registry of 2.1 will use it for the next databases with native clients.
"""

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

log = logging.getLogger(__name__)


class DriverUnavailable(Exception):
    """A driver cannot be used on this machine.

    Its package, its native library or its runtime is missing. The message says what to
    install.
    """


@dataclass(frozen=True)
class Driver:
    """One way to connect to a database.

    ``available(settings)`` raises :class:`DriverUnavailable` when the driver
    cannot be used here; it must be cheap and must not connect.
    ``connect(settings, database)`` returns a DB-API connection.
    """

    name: str
    available: Callable[[dict], None]
    connect: Callable[[dict, str | None], Any]


def names(drivers: tuple[Driver, ...]) -> list[str]:
    return [driver.name for driver in drivers]


def chosen(label: str, drivers: tuple[Driver, ...], settings: dict) -> Driver | None:
    """The driver the connection names, or ``None`` when it names none."""
    name = settings.get("driver")
    if not name:
        return None
    for driver in drivers:
        if driver.name == str(name).lower():
            return driver
    raise ValueError(
        f"{label} connection: unknown driver {name!r}; expected one of {names(drivers)}"
    )


def connect(
    label: str,
    drivers: tuple[Driver, ...],
    settings: dict,
    database: str | None = None,
):
    """A DB-API connection with the driver the connection names.

    Else it is the first one that works here (see the module's docstring).
    """
    named = chosen(label, drivers, settings)
    if named is not None:
        log.info("%s connection: using the %s driver", label, named.name)
        return named.connect(settings, database)
    reasons = []
    for driver in drivers:
        try:
            driver.available(settings)
            connection = driver.connect(settings, database)
        except DriverUnavailable as reason:
            reasons.append(f"{driver.name}: {reason}")
            log.warning(
                "%s connection: the %s driver is not available (%s); trying the next one",
                label,
                driver.name,
                reason,
            )
            continue
        log.info("%s connection: using the %s driver", label, driver.name)
        return connection
    raise DriverUnavailable(
        f"{label} connection: no driver is available. "
        + "; ".join(reasons)
        + f'. Install one, or set the connection\'s "driver" ({names(drivers)}).'
    )
