"""The ISO SQL column types (``debussy.core.contracts.types``) and the
``type_system`` of table definitions."""

import json
import re
import warnings
from pathlib import Path

import pytest

from debussy.core.contracts import types
from debussy.core.contracts.table import Column, Table
from debussy.core.deprecation import DebussyDeprecationWarning

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize(
    ("text", "canonical"),
    [
        ("character(3)", "CHAR(3)"),
        ("CHAR", "CHAR(1)"),
        ("character  varying (20)", "VARCHAR(20)"),
        ("VARCHAR", "VARCHAR"),
        ("CHARACTER LARGE OBJECT", "VARCHAR"),
        ("CLOB", "VARCHAR"),
        ("binary varying(8)", "VARBINARY(8)"),
        ("BINARY LARGE OBJECT", "VARBINARY"),
        ("INT", "INTEGER"),
        ("bigint", "BIGINT"),
        ("NUMERIC", "DECIMAL(38, 9)"),
        ("DEC(10,2)", "DECIMAL(10, 2)"),
        ("DECIMAL(10)", "DECIMAL(10, 0)"),
        ("NUMERIC(76, 38)", "DECIMAL(76, 38)"),
        ("FLOAT", "DOUBLE PRECISION"),
        ("FLOAT(24)", "REAL"),
        ("FLOAT(25)", "DOUBLE PRECISION"),
        ("double precision", "DOUBLE PRECISION"),
        ("TIME(3) WITHOUT TIME ZONE", "TIME(3)"),
        ("TIMESTAMP(6)", "TIMESTAMP"),
        ("TIMESTAMP(0)", "TIMESTAMP(0)"),
        ("timestamp with time zone", "TIMESTAMP WITH TIME ZONE"),
        ("TIMESTAMP(3) WITH TIME ZONE", "TIMESTAMP(3) WITH TIME ZONE"),
        ("INTERVAL YEAR TO MONTH", "INTERVAL YEAR TO MONTH"),
        ("INTERVAL DAY(3) TO SECOND(6)", "INTERVAL DAY(3) TO SECOND(6)"),
        ("INTERVAL", "INTERVAL"),
        ("GEOGRAPHY", "GEOGRAPHY"),
        ("INTEGER ARRAY", "INTEGER ARRAY"),
        (
            'ROW(x INT, "a ""b""" TIMESTAMP(3) WITH TIME ZONE ARRAY) ARRAY',
            'ROW("x" INTEGER, "a ""b""" TIMESTAMP(3) WITH TIME ZONE ARRAY) ARRAY',
        ),
    ],
)
def test_parse(text, canonical):
    kind = types.parse(text)
    assert str(kind) == canonical
    assert types.parse(canonical) == kind


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("VARCHR", "not an ISO SQL type"),
        ("", "expected its name"),
        (5, "expected its name"),
        ("VARCHAR(0)", "at least 1"),
        ("VARCHAR(", "ends too soon"),
        ("VARCHAR(10", "expected ',' or '"),
        ("VARCHAR(a)", "expected a number"),
        ("VARCHAR(1, 2)", "too many numbers"),
        ("DATE(3)", "unexpected"),
        ("DECIMAL(5, 6)", "scale must be"),
        ("FLOAT(54)", "between 1 and 53"),
        ("TIMESTAMP(10)", "up to nanoseconds"),
        ("TIME WITH TIME ZONE", "not supported"),
        ("DECFLOAT", "not an ISO SQL type"),
        ("INTEGER ARRAY ARRAY", "nested arrays"),
        ("INTEGER MULTISET", "unexpected"),
        ("INTERVAL MONTH TO DAY", "do not go together"),
        ("ROW(x INTEGER y DATE)", "expected ',' or '"),
        ("ROW(1 INTEGER)", "expected a field name"),
        ("INTEGER;", "not an ISO SQL type"),
    ],
)
def test_parse_refuses(text, message):
    with pytest.raises(ValueError, match=message):
        types.parse(text)


@pytest.mark.parametrize(
    "text", ["TIME(9)", "TIMESTAMP(7)", "TIMESTAMP(7) WITH TIME ZONE"]
)
def test_fractional_seconds_go_up_to_nanoseconds(text):
    kind = types.parse(text)
    assert str(kind) == text
    assert types.is_exact_time(kind)


@pytest.mark.parametrize("text", ["TIMESTAMP", "TIME(6)", "DATE", "DECIMAL(20, 2)"])
def test_other_types_are_not_exact_times(text):
    assert not types.is_exact_time(types.parse(text))


def test_fit_seconds_drops_what_the_target_does_not_hold(caplog):
    column, kind = {"name": "c"}, types.parse("TIMESTAMP(7)")
    assert types.fit_seconds(column, kind, 7, "it") == kind
    assert not caplog.records
    assert str(types.fit_seconds(column, kind, 6, "it")) == "TIMESTAMP"
    assert "Column c: TIMESTAMP(7) has 7 digits" in caplog.text


def test_a_bigquery_name_in_iso_says_what_to_use():
    with pytest.raises(ValueError, match="type_system bigquery: use VARCHAR"):
        types.parse("STRING")


@pytest.mark.parametrize(
    ("text", "iso"),
    [
        ("TIMESTAMP", "TIMESTAMP WITH TIME ZONE"),
        ("DATETIME", "TIMESTAMP"),
        ("INTEGER", "BIGINT"),
        ("float", "DOUBLE PRECISION"),
        ("NUMERIC", "DECIMAL(38, 9)"),
        ("BIGNUMERIC", "DECIMAL(76, 38)"),
        ("GEOGRAPHY", "GEOGRAPHY"),
    ],
)
def test_the_same_words_mean_bigquery_types_in_its_type_system(text, iso):
    assert str(types.parse(text, "bigquery")) == iso


def test_a_type_system_refuses_the_types_of_the_other():
    with pytest.raises(ValueError, match="type_system: iso"):
        types.parse("DECIMAL(10, 2)", "bigquery")
    with pytest.raises(ValueError, match="Unknown type_system 'oracle'"):
        types.parse("DATE", "oracle")


def test_the_synthetic_schema_accepts_only_types_that_parse():
    schema = json.loads(
        (REPO_ROOT / "docs/schemas/synthetic_to_rdbms.schema.json").read_text()
    )
    pattern = re.compile(schema["$defs"]["column"]["properties"]["type"]["pattern"])
    for text in (
        "CHARACTER VARYING(5)",
        "DECIMAL(10, 2)",
        "TIME(3) WITHOUT TIME ZONE",
        "TIMESTAMP(6) WITH TIME ZONE",
        "CLOB",
        "JSON",
    ):
        assert pattern.match(text)
        types.parse(text)
    for text in ("TIME WITH TIME ZONE", "TIMESTAMP(9)", "STRING"):
        assert not pattern.match(text)


def test_a_definition_in_iso():
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        table = Table.load_from_dict(
            {
                "type_system": "iso",
                "fields": [
                    {"name": "price", "data_type": "decimal(10,2)"},
                    {"name": "tags", "data_type": "VARCHAR ARRAY"},
                    {"name": "point", "data_type": "ROW(x INTEGER, y INTEGER ARRAY)"},
                    {
                        "name": "items",
                        "data_type": "ROW",
                        "constraint": "repeated",
                        "fields": [{"name": "at", "data_type": "TIMESTAMP"}],
                    },
                ],
            }
        )
    price, tags, point, items = table.columns()
    assert price["type"] == "DECIMAL(10, 2)"
    assert "type_system" not in price
    assert (tags["type"], tags["mode"]) == ("VARCHAR", "REPEATED")
    assert point["type"] == "ROW"
    assert [(f["name"], f["type"], f["mode"]) for f in point["fields"]] == [
        ("x", "INTEGER", "NULLABLE"),
        ("y", "INTEGER", "REPEATED"),
    ]
    assert (items["type"], items["mode"]) == ("ROW", "REPEATED")
    assert items["fields"][0]["type"] == "TIMESTAMP"
    assert "type_system" not in items["fields"][0]


@pytest.mark.parametrize(
    ("field", "message"),
    [
        ({"data_type": "ROW"}, "Column c: a ROW needs fields"),
        (
            {"data_type": "DATE", "fields": [{"name": "x", "data_type": "DATE"}]},
            "only a ROW has fields",
        ),
        (
            {
                "data_type": "ROW(x DATE)",
                "fields": [{"name": "x", "data_type": "DATE"}],
            },
            "give its fields once",
        ),
        ({"data_type": "DATTE"}, "Column c: Invalid column type 'DATTE'"),
    ],
)
def test_a_wrong_column_names_itself(field, message):
    with pytest.raises(ValueError, match=re.escape(message)):
        Table.load_from_dict({"type_system": "iso", "fields": [{"name": "c", **field}]})


def test_a_definition_without_type_system_warns_once_and_names_its_file(tmp_path):
    path = tmp_path / "actor.yaml"
    path.write_text(
        "fields:\n"
        "  - {name: id, data_type: INT64}\n"
        "  - {name: at, data_type: TIMESTAMP}\n"
    )
    with pytest.warns(DebussyDeprecationWarning, match="actor.yaml") as caught:
        table = Table.load_from_file(str(path))
    assert len(caught) == 1
    assert [column["type"] for column in table.columns()] == [
        "BIGINT",
        "TIMESTAMP WITH TIME ZONE",
    ]


def test_an_error_names_the_file(tmp_path):
    path = tmp_path / "actor.yaml"
    path.write_text("type_system: iso\nfields:\n  - {name: id, data_type: INT64}\n")
    with pytest.raises(ValueError, match="actor.yaml: Column id: .*use BIGINT"):
        Table.load_from_file(str(path))


def test_type_system_bigquery_does_not_warn():
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        table = Table.load_from_dict(
            {
                "type_system": "bigquery",
                "fields": [{"name": "at", "data_type": "DATETIME"}],
            }
        )
    assert table.columns()[0]["type"] == "TIMESTAMP"


def test_a_column_built_in_python():
    column = Column(name="a", description=None, type="TIMESTAMP(3)", type_system="iso")
    assert column.type == "TIMESTAMP(3)"
    with pytest.warns(DebussyDeprecationWarning, match="Column a has no type_system"):
        assert Column(name="a", description=None, type="STRING").type == "VARCHAR"


def test_action_params_without_type_system_are_read_as_bigquery():
    columns = [
        {"name": "at", "type": "TIMESTAMP"},
        {"name": "r", "type": "RECORD", "fields": [{"name": "x", "type": "INT64"}]},
        {"name": "untyped"},
    ]
    with pytest.warns(DebussyDeprecationWarning, match="columns param"):
        at, record, untyped = types.iso_columns(columns, None)
    assert at["type"] == "TIMESTAMP WITH TIME ZONE"
    assert (record["type"], record["fields"][0]["type"]) == ("ROW", "BIGINT")
    assert untyped["type"] == "VARCHAR"
    assert types.iso_columns(columns[:1], "iso")[0]["type"] == "TIMESTAMP"
    assert types.iso_columns(None, None) is None
    with pytest.warns(DebussyDeprecationWarning, match="column_types param"):
        assert types.iso_types({"a": "INT64"}, None) == {"a": "BIGINT"}


def test_action_params_take_inline_arrays_and_rows():
    tags, point = types.iso_columns(
        [
            {"name": "tags", "type": "VARCHAR ARRAY"},
            {"name": "point", "type": "ROW(x INT)"},
        ],
        "iso",
    )
    assert (tags["type"], tags["mode"]) == ("VARCHAR", "REPEATED")
    assert (point["type"], point["fields"]) == (
        "ROW",
        [{"name": "x", "type": "INTEGER"}],
    )
