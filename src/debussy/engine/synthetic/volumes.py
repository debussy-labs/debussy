"""How many rows a table has over time, read and checked."""

import datetime as dt
from dataclasses import dataclass

from debussy.engine.synthetic import reading

#: The period of the initial rows of a table without ``volume.history``.
DEFAULT_HISTORY = "365d"

_RATES = {"per_minute": "minute", "per_hour": "hour", "per_day": "day"}


@dataclass(frozen=True)
class Children:
    """How many rows of a table each row of its ``parent`` has."""

    parent: str
    values: tuple[int, ...] = ()
    weights: tuple[float, ...] = ()
    #: The mean of a Poisson distribution, instead of ``values`` and ``weights``.
    mean: float = 0


@dataclass(frozen=True)
class Volume:
    """How many rows a table has over time."""

    initial: int
    history: dt.timedelta
    #: The new rows of each ``per`` (``minute``, ``hour`` or ``day``), on average.
    rate: float = 0
    per: str = "day"
    poisson: bool = False
    hour_of_day: tuple[float, ...] = ()
    weekday: tuple[float, ...] = ()
    month: tuple[float, ...] = ()
    #: The part by which the rows grow each year: 0.5 is half more.
    growth: float = 0
    #: How many rows each row of another table has, instead of all of the above.
    children: Children | None = None

    @property
    def is_even(self) -> bool:
        """Whether every moment is as likely to have a row."""
        return not (self.hour_of_day or self.weekday or self.month or self.growth)


def read_volume(value, where: str) -> Volume:
    """The ``volume`` of a movement."""
    volume = reading.mapping(value, where)
    if "per_parent" in volume:
        reading.known_keys(volume, ("per_parent",), f"{where} with per_parent")
        children = _read_children(volume["per_parent"], f"{where}: per_parent")
        return Volume(0, reading.duration(DEFAULT_HISTORY, where), children=children)
    keys = ("initial", "history", *_RATES, "seasonality", "growth")
    reading.known_keys(volume, keys, where)
    rates = [key for key in _RATES if key in volume]
    if len(rates) > 1:
        raise ValueError(f"{where}: give one rate, not {' and '.join(rates)}")
    initial = volume.get("initial", 0)
    if isinstance(initial, bool) or not isinstance(initial, int) or initial < 0:
        raise ValueError(f"{where}: initial must be a number of rows, not {initial!r}")
    if not (initial or rates):
        raise ValueError(
            f"{where}: give initial, per_parent, or one of {', '.join(_RATES)}"
        )
    rate, poisson = volume.get(rates[0]) if rates else 0, False
    if isinstance(rate, dict):
        reading.known_keys(rate, ("poisson",), f"{where}: {rates[0]}")
        options = reading.mapping(rate.get("poisson"), f"{where}: {rates[0]}: poisson")
        reading.known_keys(options, ("lam",), f"{where}: {rates[0]}: poisson")
        rate, poisson = options.get("lam"), True
    seasonality = reading.mapping(
        volume.get("seasonality") or {}, f"{where}: seasonality"
    )
    reading.known_keys(
        seasonality, ("hour_of_day", "weekday", "month"), f"{where}: seasonality"
    )
    growth = reading.number(volume.get("growth", 0), f"{where}: growth")
    if growth <= -1:
        raise ValueError(f"{where}: growth must be more than -1, not {growth!r}")
    return Volume(
        initial=initial,
        history=reading.duration(
            volume.get("history", DEFAULT_HISTORY), f"{where}: history"
        ),
        rate=reading.number(rate, f"{where}: {rates[0] if rates else 'rate'}", low=0),
        per=_RATES[rates[0]] if rates else "day",
        poisson=poisson,
        hour_of_day=_weights(seasonality, "hour_of_day", 24, where),
        weekday=_weights(seasonality, "weekday", 7, where),
        month=_weights(seasonality, "month", 12, where),
        growth=growth,
    )


def _weights(seasonality: dict, key: str, count: int, where: str) -> tuple[float, ...]:
    if key not in seasonality:
        return ()
    where = f"{where}: seasonality: {key}"
    weights = reading.items(seasonality[key], where)
    if len(weights) != count:
        raise ValueError(f"{where} needs {count} weights, not {len(weights)}")
    return reading.weights(weights, where)


def _read_children(value, where: str) -> Children:
    children = reading.mapping(value, where)
    reading.known_keys(children, ("movement", "values", "weights", "poisson"), where)
    parent = reading.identifier(children.get("movement"), f"{where}: movement")
    if ("values" in children) == ("poisson" in children):
        raise ValueError(f"{where}: give values or poisson")
    if "poisson" in children:
        reading.known_keys(children, ("movement", "poisson"), f"{where} with poisson")
        options = reading.mapping(children["poisson"], f"{where}: poisson")
        reading.known_keys(options, ("lam",), f"{where}: poisson")
        mean = reading.number(options.get("lam"), f"{where}: poisson: lam", low=0)
        return Children(parent, mean=mean)
    values = reading.items(children["values"], f"{where}: values")
    for number in values:
        if isinstance(number, bool) or not isinstance(number, int) or number < 0:
            raise ValueError(f"{where}: values must be numbers of rows, not {number!r}")
    weights = children.get("weights", [1] * len(values))
    if len(reading.items(weights, f"{where}: weights")) != len(values):
        raise ValueError(f"{where}: give one weight for each of the values")
    return Children(
        parent, tuple(values), reading.weights(weights, f"{where}: weights")
    )
