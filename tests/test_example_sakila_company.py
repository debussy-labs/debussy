"""The three databases of ``examples/sakila_company`` agree, though each one has its own
pipeline: what two of them share has to be defined the same way in both."""

import csv
from pathlib import Path

import pytest
import yaml

GENERATION = (
    Path(__file__).resolve().parents[1] / "examples/sakila_company/data_generation"
)


def _pipeline(system: str) -> dict:
    folder = GENERATION / f"sakila_{system}_generation"
    return yaml.safe_load((folder / "composition.yaml").read_text())


def _table(system: str, name: str) -> dict:
    return next(m for m in _pipeline(system)["movements"] if m["name"] == name)


def _generators(table: dict) -> dict:
    return {column["name"]: column["generator"] for column in table["columns"]}


def test_the_databases_have_the_same_seed_and_dates():
    store, *others = (_pipeline(system) for system in ("store", "catalog", "crm"))
    for other in others:
        assert other["generator"] == store["generator"]
        for key in ("schedule", "start_date", "end_date"):
            assert other["pipeline"][key] == store["pipeline"][key]


@pytest.mark.parametrize("name", ["customer", "rental"])
def test_the_stores_and_the_crm_have_the_same_rows(name):
    store, crm = _table("store", name), _table("crm", name)
    assert crm["volume"] == store["volume"]
    ours, theirs = _generators(crm), _generators(store)
    shared = ours.keys() & theirs.keys()
    assert {f"{name}_id", "last_update"} < shared
    for column in shared:
        assert ours[column] == theirs[column]


def test_each_customer_has_an_address_after_the_ones_of_the_stores():
    stores = len(_table("store", "store")["rows"])
    addresses = _table("store", "address")["volume"]
    customers = _table("crm", "customer")
    assert _generators(customers)["address_id"] == {"sequence": {"start": stores + 1}}
    assert addresses == {
        **customers["volume"],
        "initial": customers["volume"]["initial"] + stores,
    }


def test_the_stock_has_only_films_of_the_catalog():
    path = GENERATION / "sakila_catalog_generation/film.csv"
    films = [int(row["film_id"]) for row in csv.DictReader(path.open())]
    generator = _generators(_table("store", "inventory"))["film_id"]
    assert generator == {"uniform": {"low": min(films), "high": max(films)}}
    assert films == list(range(min(films), max(films) + 1))
