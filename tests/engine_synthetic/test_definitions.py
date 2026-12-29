"""The tables of a ``synthetic_to_rdbms`` pipeline: what is read, and what is refused."""

import datetime as dt
from decimal import Decimal

import pytest

from debussy.engine.synthetic.definitions import read_tables
from tests.engine_synthetic.tables import child, column, table


def _read(movement: dict):
    return read_tables([movement])[movement["name"]]


def test_a_table_is_read_with_its_defaults():
    found = _read(table())
    assert found.volume.history == dt.timedelta(days=365)
    assert found.volume.rate == 0
    assert found.primary_key == ("things_id",)
    assert found.columns["things_id"].options == {"start": 1, "step": 1}
    assert found.foreign_keys == ()
    assert found.updates == {}
    assert found.deleted_at is None


def test_the_values_of_the_author_have_the_type_of_the_column():
    found = _read(
        table(
            columns=[
                column("price", "DECIMAL(5, 2)", {"constant": 1.5}),
                column("day", "DATE", {"choice": {"values": ["2026-01-02"]}}),
            ]
        )
    )
    assert found.columns["price"].options == Decimal("1.50")
    assert found.columns["day"].options["values"] == [dt.date(2026, 1, 2)]


def test_the_tables_come_after_the_ones_they_reference():
    movements = [child("b", "a"), child("c", "b"), table("c")]
    assert list(read_tables(movements)) == ["c", "b", "a"]


def test_a_reference_to_the_same_table_may_be_null():
    found = _read(
        table(
            columns=[column("parent", "BIGINT", {"reference": {}})],
            foreign_keys=[
                {
                    "columns": ["parent"],
                    "references": {"movement": "things", "columns": ["things_id"]},
                }
            ],
        )
    )
    assert found.parents == set()
    assert found.is_nullable(found.columns["parent"])
    assert not found.is_nullable(found.columns["created_at"])


def test_a_cycle_between_tables_is_refused():
    with pytest.raises(ValueError, match="form a cycle.*a -> b|form a cycle.*b -> a"):
        read_tables([child("b", "a"), child("a", "b")])


def test_two_movements_with_one_name_are_refused():
    with pytest.raises(ValueError, match="Two movements are named 'things'"):
        read_tables([table(), table()])


def _with_column(**changes) -> dict:
    return table(columns=[{**column("x", "BIGINT", {"constant": 1}), **changes}])


def _numeric(**generator) -> dict:
    return _with_column(generator=generator)


@pytest.mark.parametrize(
    ("movement", "message"),
    [
        ("text", "A movement must be a mapping"),
        (table(name="a table"), "must be a name of letters"),
        (table(colour="red"), "Movement things: unknown colour"),
        (table() | {"columns": []}, "columns must be a list with at least one"),
        (table(columns=[column("created_at", "DATE", {"constant": None})]), "two col"),
        (_with_column(type="INT64"), "column x: .*INT64"),
        (_with_column(type="INTERVAL"), "no values of the type INTERVAL"),
        (_with_column(size=3), "column x: unknown size"),
        (_with_column(null_fraction=2), "null_fraction must be from 0 to 1"),
        (_with_column(generator="faker"), "generator must be a mapping"),
        (_with_column(generator={}), "generator needs one of sequence, faker"),
        (_numeric(script={}), "unknown script .valid: sequence, faker"),
        (_numeric(callable={}), "function must be module:name, .* not None"),
        (_numeric(callable={"function": "shop.values"}), "function must be module"),
        (_numeric(callable={"function": "a:b()"}), "function must be module:name"),
        (_numeric(callable={"function": "a:b", "args": {}}), "unknown args"),
        (_numeric(callable={"function": "a:b", "params": [1]}), "must be a mapping"),
        (
            _numeric(callable={"function": "a:b", "params": {"x y": 1}}),
            "params: a name must be a name of letters",
        ),
        (_numeric(callable={"function": "a:b"}, unique=True), "unique is for"),
        (_numeric(constant=1, sequence={}), "not constant and sequence"),
        (_numeric(constant="many"), "'many' is not a value of the type BIGINT"),
        (_numeric(constant=1.5), "1.5 does not fit in the type BIGINT"),
        (_numeric(sequence={"start": 0}), "start must be an integer from 1"),
        (_numeric(created_at={"now": 1}), "unknown now .it takes no keys"),
        (_numeric(created_at={}), "created_at is for the types DATE"),
        (_numeric(faker="Name"), "needs the name of a provider"),
        (_numeric(faker={"provider": "name", "args": 1}), "args must be a mapping"),
        (_numeric(choice={"values": [1], "weights": [1, 2]}), "one weight for each"),
        (_numeric(choice={"values": [1], "weights": [0]}), "more than 0"),
        (_numeric(uniform={"low": 2, "high": 1}), "low is over high"),
        (_numeric(uniform={"low": 2}), "high must be a number, not None"),
        (_numeric(normal={"mean": 2, "sd": 0}), "sd must be more than 0"),
        (_numeric(zipf={"a": 1}), "a must be more than 1"),
        (_numeric(constant=1, min=1), "min is for uniform"),
        (_numeric(poisson={"lam": 1}, min=2, max=1), "min is over max"),
        (_numeric(poisson={"lam": 1}, round=-1), "round must be a number of digits"),
        (_numeric(poisson={"lam": 1}, unique=True), "unique is for a sequence"),
        (_numeric(constant=1, unique="yes"), "unique must be true or false"),
        (
            _with_column(type="VARCHAR", generator={"zipf": {"a": 2}}),
            "zipf is for the types SMALLINT.*, not VARCHAR",
        ),
        (_numeric(reference={}), "the columns of foreign_keys, and only they"),
    ],
)
def test_a_column_that_is_refused(movement, message):
    with pytest.raises(ValueError, match=message):
        read_tables([movement])


@pytest.mark.parametrize(
    ("volume", "message"),
    [
        ("many", "volume must be a mapping"),
        ({"history": "30d"}, "give initial, per_parent, or one of"),
        ({"initial": -1}, "initial must be a number of rows"),
        ({"initial": True}, "initial must be a number of rows"),
        ({"per_hour": 1, "per_day": 2}, "give one rate, not per_hour and per_day"),
        ({"per_hour": "x"}, "per_hour must be a number"),
        ({"per_hour": {"poisson": {}}}, "per_hour must be a number, not None"),
        ({"per_hour": {"normal": {}}}, "per_hour: unknown normal"),
        ({"initial": 1, "history": "1 year"}, "history must be a number of minutes"),
        ({"initial": 1, "seasonality": {"weekday": [1]}}, "weekday needs 7 weights"),
        ({"initial": 1, "seasonality": {"weekday": [0] * 7}}, "more than 0"),
    ],
)
def test_a_volume_that_is_refused(volume, message):
    with pytest.raises(ValueError, match=message):
        _read(table(volume=volume))


def _keyed(kind: str, generator: dict, **more) -> dict:
    movement = table(columns=[column("code", kind, generator, **more)])
    return movement | {"primary_key": ["code"]}


@pytest.mark.parametrize(
    ("movement", "message"),
    [
        (table() | {"primary_key": ["id"]}, "the key column id is not in columns"),
        (table() | {"primary_key": ["things_id"] * 2}, "a column repeats"),
        (_keyed("VARCHAR", {"faker": "name", "unique": True}), "length of at most 450"),
        (_keyed("BIGINT", {"sequence": {}}, null_fraction=0.1), "is never null"),
        (_keyed("BIGINT", {"poisson": {"lam": 3}}), "a column that never repeats"),
        (
            _keyed("BIGINT", {"callable": {"function": "a:b"}}),
            "column code: a function cannot make a primary key",
        ),
        (
            table(
                volume={"initial": 3},
                columns=[
                    column(
                        "x", "BIGINT", {"choice": {"values": [1, 2]}, "unique": True}
                    )
                ],
            ),
            "a unique choice of 2 values",
        ),
        (
            table(
                volume={"initial": 1},
                columns=[
                    column(
                        "x", "BIGINT", {"choice": {"values": [1, 1]}, "unique": True}
                    )
                ],
            ),
            "a value repeats",
        ),
    ],
)
def test_a_key_that_is_refused(movement, message):
    with pytest.raises(ValueError, match=message):
        _read(movement)


def _changed_child(change) -> list[dict]:
    movement = child("things")
    change(movement)
    return [table(), movement]


def _key(movement: dict) -> dict:
    return movement["foreign_keys"][0]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda m: _key(m).pop("references"), "references must be a mapping"),
        (
            lambda m: _key(m)["references"].update(movement="nothing"),
            "there is no movement 'nothing'",
        ),
        (
            lambda m: _key(m)["references"].update(columns=["created_at"]),
            r"must reference the primary key of things, \(things_id\)",
        ),
        (
            lambda m: m["columns"][1].update(type="INTEGER"),
            "things_id is INTEGER, and things.things_id is BIGINT",
        ),
        (lambda m: m["foreign_keys"].append(_key(m)), "is in two foreign keys"),
        (
            lambda m: m["columns"][1].update(generator={"constant": 1}),
            "have the generator reference",
        ),
    ],
)
def test_a_foreign_key_that_is_refused(change, message):
    with pytest.raises(ValueError, match=message):
        read_tables(_changed_child(change))


def test_the_columns_of_one_foreign_key_have_one_generator():
    parent = table(columns=[column("code", "INTEGER", {"sequence": {}})])
    parent["primary_key"] = ["things_id", "code"]
    movement = table(
        "children",
        [
            column("a", "BIGINT", {"reference": {}}),
            column("b", "INTEGER", {"reference": {"zipf": {"a": 2}}}),
        ],
        foreign_keys=[
            {
                "columns": ["a", "b"],
                "references": {"movement": "things", "columns": ["things_id", "code"]},
            }
        ],
    )
    with pytest.raises(ValueError, match="a, b are one foreign key"):
        read_tables([parent, movement])


STATUS = column("status", "VARCHAR(9)", {"choice": {"values": ["new", "old"]}})


def _updates(name: str, change: dict, columns=(STATUS,)) -> dict:
    updates = {"fraction_per_window": 0.1, "columns": {name: change}}
    return table(columns=columns, updates=updates)


def _without_updated_at(movement: dict) -> dict:
    movement["columns"].pop()
    return movement


def _deletes(name: str) -> dict:
    deletes = {"fraction_per_window": 0.1, "column": name}
    return table(columns=[STATUS], soft_deletes=deletes)


REGENERATE = {"regenerate": True}


@pytest.mark.parametrize(
    ("movement", "message"),
    [
        (_updates("colour", REGENERATE), "colour is not in columns"),
        (_updates("created_at", REGENERATE), "created_at does not change"),
        (_updates("status", {"regenerate": False}), "or regenerate: true"),
        (_updates("status", {"transitions": {"new": ["x" * 10]}}), "does not fit"),
        (
            _updates(
                "x",
                REGENERATE,
                [column("x", "BIGINT", {"sequence": {}, "unique": True})],
            ),
            "sequence does not change",
        ),
        (
            _updates(
                "x",
                REGENERATE,
                [column("x", "VARCHAR(50)", {"faker": "name", "unique": True})],
            ),
            "a unique column does not change",
        ),
        (
            _updates("x", REGENERATE, [column("x", "BIGINT", {"constant": 1})]),
            "a constant has no other value",
        ),
        (
            _updates(
                "status",
                {"transitions": {"new": ["old"]}},
                [{**STATUS, "null_fraction": 0.1}],
            ),
            "transitions are for a choice or a constant that is never null",
        ),
        (
            _without_updated_at(_updates("status", REGENERATE)),
            "need a column with the generator updated_at",
        ),
        (_deletes("status"), "must be a DATE or TIMESTAMP column"),
        (_deletes("nothing"), "must be a DATE or TIMESTAMP column"),
        (table(updates={"fraction_per_window": 0.1}), "columns is required"),
        (
            table(
                columns=[column("part", "BIGINT", {"poisson": {"lam": 1}})],
                updates={"fraction_per_window": 1, "columns": {"part": REGENERATE}},
            )
            | {"primary_key": ["things_id", "part"]},
            "updates cannot change the primary key",
        ),
    ],
)
def test_changes_that_are_refused(movement, message):
    with pytest.raises(ValueError, match=message):
        _read(movement)


def test_changes_that_are_read():
    movement = _updates("status", {"transitions": {"new": ["old"]}})
    movement["columns"].append(column("gone", "TIMESTAMP", {"constant": None}))
    movement["soft_deletes"] = {"fraction_per_window": 0.2, "column": "gone"}
    found = _read(movement)
    assert found.updates == {"status": {"new": ["old"]}}
    assert (found.update_fraction, found.delete_fraction) == (0.1, 0.2)
    assert found.is_nullable(found.columns["gone"])
