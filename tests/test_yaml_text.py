"""Changes in a YAML text, which keep its comments."""

import pytest
import yaml

from debussy.application.errors import ApplicationError
from debussy.application.modeling.text import change_yaml

TEXT = """\
# Ours.
name: shop  # short
links:
  # The sale.
  sale: {from: sales, keys: [sale, customer]}  # one customer
  address:
    from: customers   # of the CRM
    keys:
      - customer
      - address

# What each source says.
satellites:
codes: {}
last: {a: 1}
"""


def changed(**changes):
    text = change_yaml(TEXT, changes)
    # What is not in the change is there, in its place.
    assert text.startswith("# Ours.\nname: shop  # short\n")
    assert "# What each source says.\n" in text
    return text


def links(**items):
    return {**yaml.safe_load(TEXT)["links"], **items}


def test_nothing_to_change():
    assert changed(links=links()) == TEXT


@pytest.mark.parametrize(
    ("changes", "old", "new"),
    [
        (
            {"links": links(sale={"from": "sales", "keys": ["sale", "x, y"]})},
            "[sale, customer]",
            "[sale, 'x, y']",
        ),
        (
            {"links": links(address={"from": "b", "keys": ["customer", "city"]})},
            "customers   # of the CRM\n    keys:\n      - customer\n      - address\n",
            "b   # of the CRM\n    keys: [customer, city]\n",
        ),
        (
            {"links": links(other={"from": "c", "keys": ["a", "b"]})},
            "      - address\n",
            "      - address\n  other: {from: c, keys: [a, b]}\n",
        ),
        (
            {"links": {"address": links()["address"]}},
            "  sale: {from: sales, keys: [sale, customer]}  # one customer\n",
            "",
        ),
        ({"links": {"buy" if k == "sale" else k: v for k, v in links().items()}},
         "  sale: {", "  buy: {"),
        (
            {"links": links(sale={"from": "s", "keys": ["a", "b"], "driving": ["a"]})},
            "{from: sales, keys: [sale, customer]}",
            "{from: s, keys: [a, b], driving: [a]}",
        ),
        ({"satellites": {"a": {"from": "x"}}},
         "satellites:\n", "satellites:\n  a: {from: x}\n"),
        ({"codes": {"a": {"from": "x"}, "b": {}}},
         "codes: {}\n", "codes:\n  a: {from: x}\n  b: {}\n"),
        ({"satellites": "none"}, "satellites:\n", "satellites: none\n"),
        ({"links": {}}, TEXT[TEXT.index("links:"):TEXT.index("\n# What")], "links: {}\n"),
        ({"last": None}, "last: {a: 1}\n", ""),
        ({"more": {"a": {"b": 1}}}, "last: {a: 1}\n",
         "last: {a: 1}\nmore: {a: {b: 1}}\n"),
    ],
)  # fmt: skip
def test_only_what_changes_is_written(changes, old, new):
    assert changed(**changes) == TEXT.replace(old, new, 1)


def test_a_long_item_is_a_block():
    columns = [f"a_long_name_of_a_column_{number}" for number in range(4)]
    text = changed(links=links(big={"from": "sales", "columns": columns}))
    assert f"  big:\n    from: sales\n    columns: [{', '.join(columns)}]\n" in text


def test_the_ends_of_the_lines_stay():
    windows = TEXT.replace("\n", "\r\n")
    found = change_yaml(windows, {"links": links(x={"from": "a"}), "codes": {"b": {}}})
    assert found.count("\n") == found.count("\r\n")
    assert change_yaml("a: 1", {"b": 2}) == "a: 1\nb: 2\n"


def test_a_change_that_does_not_fit():
    with pytest.raises(ApplicationError, match="by hand"):
        change_yaml("a: &x {b: {c: 1}}\nd: *x\n", {"d": {"b": {"c": 2}}})
