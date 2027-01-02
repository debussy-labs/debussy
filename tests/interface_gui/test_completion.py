"""The words that the editor proposes, in YAML and in SQL."""

import pytest

from debussy.interface.gui.pages.files.completion import (
    SqlNames,
    matching,
    yaml_suggestions,
)


def proposed(text, connections=()):
    """The words that fit where ``text`` has its last ``¦``."""
    position = text.index("¦")
    found = yaml_suggestions(text.replace("¦", ""), position, connections)
    if found is None:
        return None
    return [word.text for word in found.words]


def test_keys_of_the_place():
    start = "composition_type: rdbms_ingestion\nname: a\n"
    assert proposed(start + "¦") == [
        "pipeline",
        "os_env_prefix",
        "source",
        "engine",
        "movements",
    ]
    found = proposed(start + "pipeline:\n  id: a\n  ¦\n  retries: 2\nsource:\n")
    assert "max_active_runs" in found
    assert not {"id", "retries"} & set(found)
    assert proposed(start + "pipeline:\n  start_date: {year: 1, mo¦") == [
        *("month", "day", "hour", "minute", "second")
    ]
    assert proposed(start + "source: {¦}") == ["type", "name", "connection"]


def test_keys_of_a_list():
    start = "composition_type: rdbms_ingestion\nmovements:\n"
    first = proposed(start + "  - ¦")
    assert first[:2] == ["name", "extraction_query"]
    text = "  - name: a\n    extraction_query: |-\n      SELECT 1\n      FROM b\n"
    assert "name" not in proposed(start + text + "    ¦")
    # The next one has its own.
    assert "name" in proposed(start + text + "  - ¦")
    assert proposed(start + text + "    data_partitioning:\n      ¦") == [
        "storage_partition_schema",
        "destination_partition",
    ]
    assert proposed(start + "- name: a\n  ¦")[0] == "extraction_query"


def test_nothing_fits():
    start = "composition_type: rdbms_ingestion\n"
    for text in (
        "movements:\n  - extraction_query: |\n      SELECT ¦",
        "# a ¦",
        "name: ¦",
        "pipeline:\n  tags:\n    other:\n      ¦",
        "words with spaces ¦",
    ):
        assert proposed(start + text) is None
    # The names of the sources are of the user.
    assert proposed("composition_type: data_vault\nsources:\n  ¦") is None


def test_the_keys_of_a_model():
    start = "composition_type: data_vault\nlinks:\n  sale:\n"
    assert proposed(start + "    ¦") == ["from", "keys", "driving"]
    assert proposed("composition_type: data_vault\nlinks:\n  sale: {from: a, ¦") == [
        *("keys", "driving")
    ]


def test_values():
    assert "data_vault" in proposed("composition_type: da¦")
    start = "composition_type: rdbms_ingestion\n"
    assert '"@daily"' in proposed(start + 'pipeline:\n  schedule: "@¦')
    assert proposed(start + "source:\n  connection: s¦", ("shop",)) == ["shop"]
    assert proposed(start + "source:\n  connection: s¦") is None


def test_the_cursor_is_between_the_start_and_the_word():
    text = "composition_type: rdbms_ingestion\npipeline:\n  ma"
    found = yaml_suggestions(text, len(text))
    assert text[found.start :] == "ma"
    word = next(word for word in found.words if word.text == "max_active_runs")
    assert word.inserted == "max_active_runs: "


# -- SQL --------------------------------------------------------------------
@pytest.fixture
def names():
    return SqlNames(
        {"raw.orders": "orders", '"My Shop"': "My Shop"},
        {"raw.orders": [("order_id", "bigint"), ("total", "decimal")]},
    )


def words(names, text):
    position = text.index("¦")
    found = names.suggestions(text.replace("¦", ""), position)
    return found and [word.text for word in found.words]


def test_tables_after_from(names):
    assert words(names, "SELECT * FROM ¦") == ["orders", "My Shop"]
    assert words(names, "select * from raw.or¦ WHERE 1 = 1") == ["orders", "My Shop"]
    found = names.suggestions("SELECT * FROM raw.or", 20)
    assert found.start == 14
    assert [w.inserted for w in found.words] == ["raw.orders", '"My Shop"']


def test_columns_of_the_tables(names):
    assert words(names, "SELECT o.¦ FROM raw.orders AS o") == ["order_id", "total"]
    assert words(names, "SELECT orders.t¦ FROM raw.orders") == ["order_id", "total"]
    assert words(names, "SELECT x.¦ FROM raw.orders o") == []
    found = words(names, "SELECT ¦ FROM raw.orders WHERE total > 1")
    assert found[:3] == ["order_id", "total", "SELECT"]


def test_not_in_a_text(names):
    assert words(names, "SELECT 'a ¦") is None
    assert words(names, "SELECT 1 -- the ¦") is None


def test_the_tables_to_read(names):
    text = 'SELECT * FROM "My Shop" JOIN raw.orders ON 1 = 1 JOIN other'
    assert names.unknown(text) == ['"My Shop"']


def test_matching(names):
    found = names.suggestions("SELECT ", 7).words
    assert [word.text for word in matching(found, "sel")] == ["SELECT"]
    assert [word.text for word in matching(found, "jo")] == ["JOIN"]
    assert matching(found, "join")[1].text == "LEFT JOIN"
    tables = names.suggestions("SELECT * FROM ", 14).words
    assert [word.text for word in matching(tables, "raw.")] == ["orders"]
