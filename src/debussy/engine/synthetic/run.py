"""The ``synthetic.*`` actions (``debussy.core.contracts.actions.synthetic``)."""

import datetime as dt
import itertools
import json
import logging
from collections.abc import Iterator
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np

from debussy.connections import is_secret_uri, resolve_connection
from debussy.connections.orchestrated import SETTINGS, connection_reader
from debussy.engine.pandas.rdbms import connection_url
from debussy.engine.pandas.reverse_etl import database_type, upsert_frames
from debussy.engine.synthetic import changes, fakes, values
from debussy.engine.synthetic.definitions import Table, read_tables
from debussy.engine.synthetic.timeline import Timeline, microseconds
from debussy.routing import rdbms

log = logging.getLogger(__name__)

#: The rows made and written at a time.
BATCH_SIZE = 10_000


def prepare_target(
    target_type: str,
    connection: str,
    database: str,
    movements: list[dict],
    reset: bool | str = False,
    storage_conn_id: str | None = None,
) -> dict[str, list[str]]:
    """Create the tables of ``movements``, and empty them first when ``reset`` is true.

    A table that exists gets its new columns, which have to be nullable. Returns the names
    of the tables created and of the columns added.
    """
    from sqlalchemy import create_engine

    from debussy.engine.synthetic import ddl

    tables = read_tables(movements)
    settings, db_type = _target(target_type, connection, database, storage_conn_id)
    metadata = ddl.metadata(tables, rdbms.destination(db_type))
    engine = create_engine(connection_url(db_type, settings, settings["database"]))
    try:
        found = ddl.prepare(engine, metadata)
        if str(reset).strip().lower() == "true":
            ddl.empty(engine, metadata, tables)
    finally:
        engine.dispose()
    return found


def generate(
    target_type: str,
    connection: str,
    database: str,
    movement: str,
    movements: list[dict],
    seed: int,
    start_date: str,
    data_interval_start: str,
    data_interval_end: str,
    locale: str = fakes.DEFAULT_LOCALE,
    timezone: str = "UTC",
    storage_conn_id: str | None = None,
) -> dict[str, Any]:
    """Write the rows of ``movement`` created or changed in the data interval.

    ``movements`` has it and the ones it references. The first interval also writes the
    initial rows. Returns the table and the numbers of rows created, updated and deleted.
    """
    from sqlalchemy.exc import IntegrityError

    zone = ZoneInfo(timezone)
    anchor, start, end = (
        _moment(text, zone)
        for text in (start_date, data_interval_start, data_interval_end)
    )
    _check_interval(anchor, start, end)
    tables = read_tables(movements)
    table = tables[movement]
    windows = changes.Windows(anchor, start, end, timezone)
    first, last = microseconds(start), microseconds(end)
    timelines = {
        name: Timeline(t.volume, seed, name, microseconds(anchor), last, timezone)
        for name, t in tables.items()
    }
    timeline = timelines[movement]
    before, until = timeline.rows_before([first, last]).tolist()
    if windows.number == 0:
        before = 0
    if until > before:
        _check_parents(table, timelines, last)
    changed = changes.changes(table, timeline, seed, windows, first, last)
    maker = values.Values(tables, timelines, seed, locale, anchor)
    changed = _really_changed(maker, table, changed)

    settings, db_type = _target(target_type, connection, database, storage_conn_id)
    entry = rdbms.destination(db_type)
    natives = {
        name: entry.column_type(column.as_contract()).upper()
        for name, column in table.columns.items()
    }
    frames = itertools.chain(
        _created(maker, table, before, until),
        _changed(maker, table, changed),
    )
    try:
        upsert_frames(
            settings, movement, (_adapted(f, table, natives) for f in frames), db_type
        )
    except IntegrityError as error:
        raise ValueError(
            f"Table {movement} refused a row: {error.orig}. The runs go in the order of "
            f"their data intervals, from the pipeline's start_date ({anchor}), since "
            "the first one writes the initial rows. After a change to the seed or to a "
            "volume, empty the tables with the parameter reset=true"
        ) from error
    found = {
        "table": movement,
        "created": until - before,
        "updated": int((~changed.deleted).sum()),
        "deleted": int(changed.deleted.sum()),
    }
    log.info("generated %s", " ".join(f"{key}={value}" for key, value in found.items()))
    return found


def _moment(text: str, zone: ZoneInfo) -> dt.datetime:
    moment = dt.datetime.fromisoformat(text)
    return (moment if moment.tzinfo else moment.replace(tzinfo=zone)).astimezone(dt.UTC)


def _check_interval(anchor: dt.datetime, start: dt.datetime, end: dt.datetime) -> None:
    if end <= start:
        raise ValueError(
            f"The data interval is empty (from {start} to {end}), so it has no rows: "
            "run the pipeline with a start and an end, --data-interval-start and "
            "--data-interval-end in debussy run"
        )
    if end <= anchor:
        raise ValueError(
            f"The data interval ends at {end}, before the pipeline's start_date, "
            f"{anchor}, when its data starts"
        )


def _check_parents(table: Table, timelines: dict[str, Timeline], until: int) -> None:
    for name in sorted(table.parents):
        if not timelines[name].rows_before(until)[0]:
            raise ValueError(
                f"Movement {table.name} references {name}, which has no rows yet: give "
                f"the volume of {name} a number of initial rows"
            )


def _really_changed(maker: values.Values, table: Table, found: changes.Changes):
    """``found`` without the rows whose update has no transition to make."""
    if not table.updates or None in table.updates.values():
        return found
    kept = found.deleted.copy()
    previous = np.maximum(found.versions - 1, 0)
    for name in table.updates:
        column = table.columns[name]
        before = maker.path(table, column, found.rows, previous)
        after = maker.path(table, column, found.rows, found.versions)
        kept |= np.array(
            [old != new for old, new in zip(before, after, strict=True)], dtype=bool
        )
    return changes.Changes(
        found.rows[kept], found.versions[kept], found.moments[kept], found.deleted[kept]
    )


def _created(maker: values.Values, table: Table, before: int, until: int) -> Iterator:
    for first in range(before + 1, until + 1, BATCH_SIZE):
        yield maker.frame(table, np.arange(first, min(first + BATCH_SIZE, until + 1)))


def _changed(maker: values.Values, table: Table, found: changes.Changes) -> Iterator:
    for first in range(0, len(found.rows), BATCH_SIZE):
        part = slice(first, first + BATCH_SIZE)
        yield maker.frame(
            table,
            found.rows[part],
            found.versions[part],
            found.moments[part],
            found.deleted[part],
        )


def _adapted(frame, table: Table, natives: dict[str, str]):
    """``frame`` with the values that the database keeps as another type."""
    for name, column in table.columns.items():
        if column.type.name == "DECIMAL" and "DECIMAL" not in natives[name]:
            frame[name] = frame[name].map(str, na_action="ignore")
        elif column.type.name == "JSON" and natives[name] != "JSON":
            frame[name] = frame[name].map(json.dumps, na_action="ignore")
    return frame


def _target(
    target_type: str, connection: str, database: str, storage_conn_id: str | None
) -> tuple[dict, str]:
    """The settings of the ``connection``, with a database, and the database's type.

    An id is a connection of the orchestrator that runs the task, when it keeps them.
    """
    read = None if is_secret_uri(connection) else connection_reader(SETTINGS)
    settings = (
        read(connection)
        if read
        else resolve_connection(connection, storage_conn_id=storage_conn_id)
    )
    settings = {**settings, "database": settings.get("database") or database}
    return settings, database_type(settings, target_type)
