"""The changes of a model, which its YAML file keeps."""

import os
import shutil
from dataclasses import replace
from pathlib import Path

import pytest
import yaml

from debussy.application.errors import ApplicationError
from debussy.application.modeling.changes import (
    free_name,
    ordered_links,
    relate,
    remove,
    set_hub,
    set_item,
)
from debussy.application.modeling.diagram import Role
from debussy.application.modeling.draft import (
    Draft,
    RawColumns,
    read_draft,
    with_definitions,
)
from debussy.application.modeling.text import change_yaml

EXAMPLES = Path(__file__).parents[1] / "examples"
HEADER = "pipeline: {id: shop, start_date: {year: 2026, month: 1, day: 1}}\n"
VAULT = f"""\
composition_type: data_vault
name: shop
{HEADER}\
# The systems.
sources:
  crm: {{keys: {{customer: id, city: city_id}}}}  # the first
  sales: {{keys: {{sale: sale_id, customer: client, city: city}}}}
  cities: {{}}
links:
  sale: {{from: sales, keys: [sale, customer, city], driving: [sale]}}
  lives: {{from: crm, keys: [customer, city], driving: [customer]}}
satellites:
  customer: {{from: crm, key: customer, columns: [name, zone], references: {{zone: zone}}}}
  sale: {{from: sales, link: sale, columns: [total]}}
reference_tables:
  zone: {{from: cities, key: zone_id, columns: [name]}}
"""
STAR = f"""\
composition_type: dimensional_model
name: shop
{HEADER}\
sources:
  customers: {{table: crm, key: id}}
  sales: {{table: sales, key: sale_id, references: {{client: customers}}}}
dimensions:
  customer: {{from: customers, columns: [customers.name]}}
facts:
  sale:
    from: sales
    dimensions: [customer]
    where: customers.name <> 'customers.x' AND my_customers = 1
    columns:
      total: {{sql: sales.total * customers . rate}}
      name: [customers.name, sales.name]
"""


@pytest.fixture
def draft(tmp_path):
    def write(text) -> Draft:
        shutil.copy(EXAMPLES / "environment.yaml", tmp_path)
        path = tmp_path / "pipelines/shop/composition.yaml"
        path.parent.mkdir(parents=True)
        path.write_text(text, encoding="utf-8", newline="\n")
        return read_draft(path)

    return write


def names(draft):
    return {table.name for table in draft.diagram.tables}


def test_a_satellite_goes_to_the_file(draft):
    before = draft(VAULT)
    variables = dict(os.environ)
    found = set_item(
        before, "satellites", "seller", {"from": "sales", "key": "sale",
        "columns": {"who": "seller"}, "references": {}},
    )  # fmt: skip
    assert names(found) - names(before) == {"sat_seller"}
    line = "  seller: {from: sales, key: sale, columns: {who: seller}}\n"
    assert found.text == VAULT.replace("reference_tables:", f"{line}reference_tables:")
    assert found.is_changed
    assert before.path.read_text(encoding="utf-8") == VAULT
    saved = found.save()
    assert not saved.is_changed
    assert before.path.read_text(encoding="utf-8") == found.text
    assert dict(os.environ) == variables
    with pytest.raises(ApplicationError, match="another program"):
        before.save()


def test_what_the_model_cannot_have_is_refused(draft):
    before = draft(VAULT)
    sale = before.section("links")["sale"]
    with pytest.raises(ApplicationError, match=r"^links\.sale\.keys: a link has two"):
        set_item(before, "links", "sale", sale | {"keys": ["sale"]}, "sale")
    with pytest.raises(ApplicationError, match="There is another lives"):
        set_item(before, "links", "lives", sale, "sale")
    with pytest.raises(ApplicationError, match="Give it a name"):
        set_item(before, "links", "", sale)
    assert free_name(before, "links", "sale") == "sale_2"


def test_another_name_goes_everywhere(draft):
    found = draft(VAULT)
    links, codes = found.section("links"), found.section("reference_tables")
    found = set_item(found, "links", "bought", links["sale"], "sale")
    assert found.section("satellites")["sale"]["link"] == "bought"
    found = set_item(found, "reference_tables", "region", codes["zone"], "zone")
    assert found.section("satellites")["customer"]["references"] == {"zone": "region"}

    found = set_hub(found, "client", {"crm": "id", "sales": "client"}, "customer")
    assert found.section("links")["bought"]["keys"] == ["sale", "client", "city"]
    assert found.section("links")["lives"]["driving"] == ["client"]
    assert found.section("satellites")["customer"]["key"] == "client"
    assert "hub_client" in names(found)
    # Nothing else is written again.
    assert "  crm: {keys: {client: id, city: city_id}}  # the first\n" in found.text


def test_change_the_sources_of_a_hub(draft):
    found = set_hub(draft(VAULT), "zone", {"cities": "zone_id"})
    assert found.section("sources")["cities"] == {"keys": {"zone": "zone_id"}}
    with pytest.raises(ApplicationError, match="There is another zone"):
        set_hub(found, "zone", {"cities": "zone_id"}, "sale")
    # The link that a source gives needs the key in it.
    with pytest.raises(ApplicationError, match="lives"):
        set_hub(found, "customer", {"sales": "client"}, "customer")


@pytest.mark.parametrize(
    ("role", "name", "others", "left"),
    [
        (Role.HUB, "customer", ["sat_customer", "link_lives"], {"link_sale"}),
        (Role.HUB, "sale", [], {"link_sale", "sat_sale"}),
        (Role.LINK, "sale", ["sat_sale"], {"hub_sale"}),
        (Role.REFERENCE, "zone", [], {"sat_customer"}),
        (Role.SATELLITE, "sale", [], {"link_sale"}),
        (None, "crm", ["link_lives", "sat_customer"], {"hub_customer"}),
    ],
)
def test_what_goes_out(draft, role, name, others, left):
    before = draft(VAULT)
    found, gone = remove(before, role, name)
    assert gone == others
    assert left <= names(found)
    assert not set(gone) & names(found)
    assert "# The systems.\n" in found.text


def test_a_star(draft):
    found = draft(STAR)
    assert not found.over_vault
    assert found.vault is None
    sources = found.section("sources")
    found = set_item(found, "sources", "people", sources["customers"], "customers")
    assert found.section("sources")["sales"]["references"] == {"client": "people"}
    assert found.section("dimensions")["customer"]["from"] == "people"
    fact = found.section("facts")["sale"]
    # Not in a text, nor in a longer name.
    assert fact["where"] == "people.name <> 'customers.x' AND my_customers = 1"
    assert fact["columns"]["total"] == {"sql": "sales.total * people . rate"}
    assert fact["columns"]["name"] == ["people.name", "sales.name"]

    dimension = found.section("dimensions")["customer"]
    found = set_item(found, "dimensions", "person", dimension, "customer")
    assert found.section("facts")["sale"]["dimensions"] == ["person"]
    found, gone = remove(found, Role.DIMENSION, "person")
    assert names(found) == {"fact_sale"}
    assert gone == []


def test_the_raw_tables_of_the_project(tmp_path):
    name = "sqlite_sakila_ingestion"
    shutil.copytree(EXAMPLES / "data_ingestion" / name, tmp_path / "pipelines" / name)
    shutil.copy(EXAMPLES / "environment.yaml", tmp_path)
    # `debussy schema` names the files without what the tables begin with.
    for file in (tmp_path / "pipelines" / name / "table_schemas").iterdir():
        file.rename(file.with_name(file.name.removeprefix("sqlite_sakila_")))
    composition = tmp_path / "pipelines" / name / "composition.yaml"
    text = composition.read_text(encoding="utf-8")
    composition.write_text(
        text.replace("table_schemas/sqlite_sakila_", "table_schemas/"), encoding="utf-8"
    )
    broken = tmp_path / "pipelines/broken.yaml"
    broken.write_text("composition_type: rdbms_ingestion\n", encoding="utf-8")
    path = tmp_path / "pipelines/vault/composition.yaml"
    path.parent.mkdir()
    path.write_text(
        f"composition_type: data_vault\nname: v\n{HEADER}"
        "table_definitions: {x: y}\nsources: {x_a: {keys: {a: id}}}\n",
        encoding="utf-8",
    )
    (path.parent / "y").mkdir()
    definition = {
        "type_system": "iso",
        "fields": [
            {"name": "id", "data_type": "BIGINT"},
            {"name": "_ts_ingestion", "data_type": "TIMESTAMP"},
        ],
    }
    (path.parent / "y/a.yaml").write_text(yaml.safe_dump(definition), encoding="utf-8")
    found = read_draft(path)
    assert found.columns_of("x_a") == ("id",)
    assert found.columns_of("nope") == ()
    (table,) = [name for name in found.raw if name.endswith("film_actor")]
    assert "actor_id" in found.columns_of(table)
    changed = set_item(found, "sources", table, {"keys": {"actor": "actor_id"}})
    folder = f"../{name}/table_schemas"
    assert changed.values["table_definitions"] == {"x": "y", "sqlite_sakila": folder}
    assert with_definitions(changed, table) == {}
    assert read_draft(broken) is None


def test_a_list_of_folders_of_definitions(draft):
    found = draft(VAULT)
    raw = {"new": RawColumns(("id",), found.path.parent / "defined")}
    found = replace(found, raw=raw)
    assert with_definitions(found, "new") == {}  # the columns are not checked
    for folders in ("a", ["a"]):
        text = change_yaml(found.text, {"table_definitions": folders})
        given = replace(found, text=text)
        assert with_definitions(given, "new") == {"table_definitions": ["a", "defined"]}


def test_a_star_over_a_vault():
    path = EXAMPLES / "sakila_company/data_transformation/sakila_star_schema"
    found = read_draft(path / "composition.yaml")
    assert found.over_vault
    assert "customer" in found.vault.hubs


def test_a_line_makes_a_relation(draft):
    found = draft(VAULT)
    found, chosen = relate(found, "hub_sale", "hub_city")
    assert chosen == "link_sale_city"
    assert found.section("links")["sale_city"] == {
        "from": "sales", "keys": ["sale", "city"], "driving": ["sale"],
    }  # fmt: skip
    found, chosen = relate(found, "hub_customer", "link_sale_city")
    assert chosen == "link_sale_city"
    keys = ["sale", "city", "customer"]
    assert found.section("links")["sale_city"]["keys"] == keys

    item = {"from": "crm", "key": "city", "columns": ["zone", "zone_id"]}
    found = set_item(found, "satellites", "city", item)
    found, chosen = relate(found, "sat_city", "ref_zone")
    assert chosen == "sat_city"
    assert found.section("satellites")["city"]["references"] == {"zone_id": "zone"}


@pytest.mark.parametrize(
    ("start", "end", "says"),
    [
        ("link_sale", "hub_sale", "has the key sale already"),
        ("link_lives", "hub_sale", "crm, which the link lives is from, has no key"),
        ("sat_sale", "ref_zone", "sat_sale has no column zone_id"),
        ("sat_sale", "hub_sale", "A line goes between two hubs"),
        ("hub_zip", "hub_sale", "The link zips relates zip and sale already"),
        ("hub_sale", "hub_other", "No source has the keys sale and other"),
    ],
)
def test_a_line_that_means_nothing(draft, start, end, says):
    found = set_hub(draft(VAULT), "other", {"cities": "id"})
    found = set_hub(found, "zip", {"sales": "zip"})
    zips = {"from": "sales", "keys": ["sale", "zip"], "driving": ["sale"]}
    found = set_item(found, "links", "zips", zips)
    with pytest.raises(ApplicationError, match=says):
        relate(found, start, end)


def test_a_line_to_a_dimension(draft):
    found = draft(STAR)
    with pytest.raises(ApplicationError, match="has the dimension customer already"):
        relate(found, "fact_sale", "dim_customer")
    with pytest.raises(ApplicationError, match="between a fact and a dimension"):
        relate(found, "dim_customer", "dim_customer")


def test_a_line_to_a_dimension_over_a_vault():
    path = EXAMPLES / "sakila_company/data_transformation/sakila_star_schema"
    found = read_draft(path / "composition.yaml")
    fact = found.section("facts")["rental"]
    gone = {**fact, "through": [], "dimensions": [], "columns": {}}
    found = set_item(found, "facts", "rental", gone, "rental")
    for name in fact["dimensions"]:
        found, chosen = relate(found, f"dim_{name}", "fact_rental")
        assert chosen == "fact_rental"
    item = found.section("facts")["rental"]
    assert item["dimensions"] == fact["dimensions"]
    assert set(item["through"]) <= set(fact["through"])
    start, links = item["key"], item["through"]
    assert ordered_links(found.vault, start, reversed(links))[0] in links
    assert ordered_links(found.vault, "store", links[:1]) == links[:1]
