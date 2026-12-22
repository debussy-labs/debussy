"""The BigQuery schema of every example's table definition does not change.

``table_resources.json`` holds each column's type and mode as Debussy sent them to
BigQuery before the ISO column types (ADR-0036), for the examples and for the 1.x ones.
BigQuery has two names for some types (``INTEGER`` and ``INT64``), which are equal here.
"""

import json
import warnings
from pathlib import Path

import pytest

from debussy.core.contracts.table import Table
from debussy.provider.cloud.gcp.bigquery.warehouse import bigquery_request

REPO_ROOT = Path(__file__).resolve().parents[2]
EXPECTED = json.loads((Path(__file__).parent / "table_resources.json").read_text())
SAME = {"INTEGER": "INT64", "FLOAT": "FLOAT64", "BOOLEAN": "BOOL", "STRUCT": "RECORD"}


def _same_names(columns: dict[str, str]) -> dict[str, str]:
    return {
        name: " ".join(SAME.get(word, word) for word in text.split())
        for name, text in columns.items()
    }


@pytest.mark.parametrize("path", EXPECTED)
def test_the_bigquery_schema_is_the_same(path, monkeypatch):
    monkeypatch.setenv("DEBUSSY__PROJECT", "p")
    monkeypatch.setenv("DEBUSSY_CONCERT__PROJECT", "p")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        table = Table.load_from_file(str(REPO_ROOT / path))
    _, request = bigquery_request(
        "warehouse.create_table",
        {"table": "p.d.t", "columns": table.columns(), "type_system": "iso"},
    )
    fields = request["table_resource"]["schema"]["fields"]
    actual = {f["name"]: " ".join(filter(None, [f["type"], f["mode"]])) for f in fields}
    assert _same_names(actual) == _same_names(EXPECTED[path])


def test_every_example_definition_is_covered():
    definitions = {
        path.relative_to(REPO_ROOT).as_posix()
        for path in (REPO_ROOT / "examples").rglob("*.yaml")
        if "data_type:" in path.read_text()
    }
    assert definitions <= set(EXPECTED)
