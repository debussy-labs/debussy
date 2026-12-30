"""Tables with listed rows, with some rows for each parent, and with a trend."""

import datetime as dt
from collections import Counter

import numpy as np
import pytest

from debussy.engine.synthetic.definitions import MAX_GIVEN_ROWS, read_tables
from debussy.engine.synthetic.timeline import Timeline, microseconds, timelines
from debussy.engine.synthetic.values import Values
from debussy.engine.synthetic.volumes import Volume
from tests.engine_synthetic.tables import child, column, table

START = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
HOUR, DAY = dt.timedelta(hours=1), dt.timedelta(days=1)
FIRST, LAST = microseconds(START), microseconds(START + 30 * DAY)


def _listed(rows, *columns, name="kinds", **more) -> dict:
    movement = {
        "name": name,
        "primary_key": [f"{name}_id"],
        "rows": rows,
        "columns": [{"name": f"{name}_id", "type": "BIGINT"}, *columns],
    }
    return movement | more


KINDS = _listed(
    [
        {"kinds_id": 30, "group": "toys", "weight": 3},
        {"kinds_id": 10, "group": "toys", "weight": 0},
        {"kinds_id": 20, "group": None, "weight": 1},
    ],
    {"name": "group", "type": "VARCHAR(9)", "description": "Where."},
)


def _children(options, parent="things", name="children", columns=(), **more) -> dict:
    movement = child(parent, name, **more)
    movement["columns"] += columns
    return movement | {"volume": {"per_parent": {"movement": parent, **options}}}


def _frames(*movements, until=LAST) -> dict:
    tables = read_tables(movements)
    lines = timelines(tables, 42, FIRST, until, "UTC")
    values = Values(tables, lines, 42, "en_US", START)
    frames = {}
    for name, found in tables.items():
        rows = np.arange(1, lines[name].total + 1)
        frames[name] = values.frame(found, rows, 0, lines[name].created(rows))
    return frames


# Listed rows


def test_the_listed_rows_are_written_as_they_are():
    kinds = read_tables([KINDS])["kinds"]
    assert kinds.is_nullable(kinds.columns["group"])
    assert not kinds.is_nullable(kinds.columns["kinds_id"])
    frame = _frames(KINDS)["kinds"]
    assert list(frame) == ["kinds_id", "group"]
    assert frame["kinds_id"].tolist() == [30, 10, 20]
    assert frame["group"].tolist() == ["toys", "toys", None]


def test_a_listed_table_may_have_generators_too():
    rows = [{"kinds_id": 1, "open": "TRUE"}, {"kinds_id": 2, "open": "false"}]
    movement = _listed(
        rows,
        {"name": "open", "type": "BOOLEAN"},
        column("created_at", "TIMESTAMP", {"created_at": {}}),
    )
    frame = _frames(movement)["kinds"]
    assert frame["open"].tolist() == [True, False]
    assert (frame["created_at"] < START.replace(tzinfo=None)).all()


def test_the_weights_of_a_reference_are_a_field_of_the_rows():
    things = child("kinds", "things", {"weights": "weight"})
    things["volume"] = {"initial": 4000}
    counts = Counter(_frames(KINDS, things)["things"]["kinds_id"].tolist())
    assert set(counts) == {30, 20}
    assert counts[30] / 4000 == pytest.approx(0.75, abs=0.02)


def test_a_reference_reaches_every_listed_row_at_any_time():
    things = child("kinds", "things") | {"volume": {"initial": 300, "history": "900d"}}
    frame = _frames(KINDS, things)["things"]
    assert set(frame["kinds_id"].head(100).tolist()) == {10, 20, 30}


def _areas(parent_id) -> dict:
    return _listed(
        [{"areas_id": 1, "kinds_id": parent_id}],
        {"name": "kinds_id", "type": "BIGINT"},
        name="areas",
        foreign_keys=[
            {
                "columns": ["kinds_id"],
                "references": {"movement": "kinds", "columns": ["kinds_id"]},
            }
        ],
    )


def test_listed_rows_may_reference_others():
    assert _frames(KINDS, _areas(20))["areas"]["kinds_id"].tolist() == [20]
    assert list(read_tables([KINDS, _areas(None)])) == ["kinds", "areas"]
    with pytest.raises(ValueError, match="kinds has no row with the key 7"):
        read_tables([KINDS, _areas(7)])


@pytest.mark.parametrize(
    ("movement", "message"),
    [
        (_listed([]), "rows must be a list with at least one item"),
        (_listed([1]), "rows must be a mapping"),
        (_listed([{"kinds_id": 1}]) | {"volume": {"initial": 1}}, "has no volume"),
        (_listed([{"kinds_id": 1}, {"id": 2}]), "row 2 of rows has no kinds_id"),
        (_listed([{"kinds_id": 1}, {"kinds_id": 1}]), "a column that never repeats"),
        (_listed([{"kinds_id": 1}, {"kinds_id": None}]), "a primary key is never null"),
        (_listed([{"kinds_id": "x"}]), "row 1: 'x' is not a value of the type BIGINT"),
        (
            _listed([{"kinds_id": 1}] * (MAX_GIVEN_ROWS + 1)),
            f"at most {MAX_GIVEN_ROWS} rows",
        ),
    ],
)
def test_listed_rows_that_are_refused(movement, message):
    with pytest.raises(ValueError, match=message):
        read_tables([movement])


@pytest.mark.parametrize(
    ("movements", "message"),
    [
        ([table(), child("things", reference={"weights": "w"})], "things has none"),
        ([KINDS, child("kinds", reference={"weights": "group"})], "the field group of"),
        (
            [KINDS, child("kinds", reference={"weights": "weight", "zipf": {"a": 2}})],
            "give zipf or weights, not both",
        ),
    ],
)
def test_weights_that_are_refused(movements, message):
    with pytest.raises(ValueError, match=message):
        read_tables(movements)


# Rows for each parent

PARENTS = table() | {"volume": {"initial": 500, "per_day": 100}}
POSITION = column("number", "SMALLINT", {"position": {}})


def test_each_parent_has_its_children_numbered_and_created_with_it():
    options = {"values": [0, 1, 4], "weights": [0.5, 0.25, 0.25]}
    frames = _frames(PARENTS, _children(options, columns=[POSITION]))
    parents, children = frames["things"], frames["children"]
    sizes = children.groupby("things_id").size()
    assert set(sizes) == {1, 4}
    assert len(sizes) / len(parents) == pytest.approx(0.5, abs=0.03)
    for _, group in children.groupby("things_id"):
        assert group["number"].tolist() == list(range(1, len(group) + 1))
    created = dict(zip(parents["things_id"], parents["created_at"], strict=True))
    assert children["created_at"].tolist() == [
        created[parent] for parent in children["things_id"]
    ]


def test_children_in_a_poisson_distribution_and_their_own_children():
    items = _children({"poisson": {"lam": 3}}, columns=[POSITION])
    items["primary_key"] = ["things_id", "number"]
    parts = _children({"values": [2]}, "children", "parts")
    parts["columns"] = [
        *parts["columns"][:1],
        column("things_id", "BIGINT", {"reference": {}}),
        column("number", "SMALLINT", {"reference": {}}),
    ]
    keys = ["things_id", "number"]
    parts["foreign_keys"] = [
        {"columns": keys, "references": {"movement": "children", "columns": keys}}
    ]
    frames = _frames(PARENTS, items, parts)
    assert len(frames["children"]) / 3500 == pytest.approx(3, abs=0.1)
    assert not frames["children"].duplicated(keys).any()
    pairs = frames["parts"][keys].drop_duplicates().reset_index(drop=True)
    assert pairs.equals(frames["children"][keys])
    assert len(frames["parts"]) == 2 * len(pairs)


def test_the_children_do_not_depend_on_the_last_interval():
    movements = PARENTS, _children({"values": [0, 1, 2]}, columns=[POSITION])
    short = _frames(*movements, until=microseconds(START + DAY))["children"]
    long = _frames(*movements)["children"]
    assert len(short) < len(long)
    assert long.head(len(short)).equals(short)


@pytest.mark.parametrize(
    ("movements", "message"),
    [
        ([_children({"values": [1]}, "x") | {"foreign_keys": []}], "generator ref"),
        (
            [table(), table("b") | {"volume": {"per_parent": {"movement": "things"}}}],
            "give values or poisson",
        ),
        (
            [
                table(),
                table("b")
                | {"volume": {"per_parent": {"movement": "things", "values": [1]}}},
            ],
            "needs one foreign key to things",
        ),
        ([table(), _children({"values": [1.5]})], "must be numbers of rows, not 1.5"),
        ([table(), _children({"values": [1], "weights": [1, 2]})], "one weight for"),
        ([table(), _children({"poisson": {}})], "lam must be a number"),
        (
            [table(), _children({"values": [1]}, reference={"zipf": {"a": 2}})],
            "the reference takes no options",
        ),
        ([table(columns=[POSITION])], "whose volume is per_parent"),
        (
            [
                table(),
                _children(
                    {"values": [1]},
                    columns=[
                        column(
                            "code",
                            "VARCHAR(9)",
                            {"choice": {"values": ["a"]}, "unique": True},
                        )
                    ],
                ),
            ],
            "no rate or per_parent",
        ),
    ],
)
def test_children_that_are_refused(movements, message):
    with pytest.raises(ValueError, match=message):
        read_tables(movements)


# Trend and months


def _rows(volume: Volume, *moments, until=START) -> list[int]:
    line = Timeline(volume, 42, "t", FIRST, microseconds(until), "UTC")
    return np.diff(line.rows_before([microseconds(m) for m in moments])).tolist()


def test_the_rows_grow_each_year_from_the_rate_at_the_start():
    volume = Volume(3000, 730 * DAY, 100, "day", growth=1)
    before = _rows(volume, START - 730 * DAY, START - 365 * DAY, START)
    assert sum(before) == 3000
    assert before[1] / before[0] == pytest.approx(2, abs=0.02)
    end = START + 731 * DAY
    after = _rows(volume, START, START + DAY, end - DAY, end, until=START + 731 * DAY)
    assert after[0] == pytest.approx(100, abs=1)
    assert after[2] == pytest.approx(400, abs=2)


def test_the_months_weigh_the_history_and_the_new_rows():
    months = tuple(float(month in (6, 7)) for month in range(1, 13))
    volume = Volume(1000, 365 * DAY, 10, "day", month=months)
    june, august = (dt.datetime(2025, m, 1, tzinfo=dt.UTC) for m in (6, 8))
    assert _rows(volume, june, august, START) == [1000, 0]
    june, august = (moment.replace(year=2026) for moment in (june, august))
    found = _rows(volume, START, june, august, until=START + 365 * DAY)
    assert found[0] == 0
    assert found[1] == pytest.approx(61 * 60, abs=1)


def test_the_hours_weigh_the_history():
    hours = tuple(float(hour == 9) for hour in range(24))
    volume = Volume(100, 10 * DAY, hour_of_day=hours)
    line = Timeline(volume, 42, "t", FIRST, FIRST, "UTC")
    created = line.created(np.arange(1, 101)).astype("datetime64[us]").tolist()
    assert {moment.hour for moment in created} == {9}
    assert len({moment.date() for moment in created}) == 10


def test_a_history_with_no_weight_is_even():
    # One day of history, a Wednesday, and rows on Mondays only.
    volume = Volume(24, DAY, weekday=(1.0, 0, 0, 0, 0, 0, 0))
    assert _rows(volume, START - DAY, START) == [24]


def test_a_table_that_shrinks_too_much_is_refused():
    with pytest.raises(ValueError, match="growth must be more than -1"):
        read_tables([table() | {"volume": {"initial": 1, "growth": -1}}])
