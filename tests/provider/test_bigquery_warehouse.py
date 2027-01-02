"""The warehouse actions on BigQuery: neutral params -> BigQuery requests."""

from unittest.mock import MagicMock, Mock

import pytest

from debussy.core.contracts.rows import Rows
from debussy.provider.cloud.gcp.bigquery import client, warehouse
from debussy.provider.cloud.gcp.bigquery.types import ISO_TYPES
from debussy.provider.cloud.gcp.bigquery.warehouse import bigquery_request

COLUMNS = [{"name": "id", "type": "INT64"}]


def test_create_table():
    action, params = bigquery_request(
        "warehouse.create_table",
        {
            "table": "p.d.t",
            "columns": COLUMNS,
            "partitioning": {"type": "DAY", "field": "ts", "expiration_ms": None},
            "connection_id": "c",
            "location": "US",  # unknown params go to BigQuery as they are
        },
    )
    assert action == "bigquery.create_table"
    assert params == {
        "project_id": "p",
        "dataset_id": "d",
        "table_id": "t",
        "table_resource": {
            "schema": {"fields": COLUMNS},
            "timePartitioning": {"type": "DAY", "expirationMs": None, "field": "ts"},
        },
        "gcp_conn_id": "c",
        "if_exists": "log",
        "location": "US",
    }


@pytest.mark.parametrize("action", ["warehouse.create_table", "warehouse.update_table"])
def test_descriptions_belong_to_the_table_resource(action, caplog):
    inner = {"name": "total", "type": "BIGINT", "description": "€" * 1024 + "private"}
    order = {
        "name": "order",
        "type": "ROW",
        "fields": [inner],
        "description": "Paid order",
    }
    params = {
        "table": "p.d.t",
        "columns": [order],
        "type_system": "iso",
        "description": "x" * 16384 + "private",
    }
    _, request = bigquery_request(action, params)
    assert "description" not in request
    resource = request["table_resource"]
    assert resource["description"] == "x" * 16384
    (field,) = resource["schema"]["fields"]
    assert field["description"] == "Paid order"
    assert field["fields"][0]["description"] == "€" * 1024
    assert "1024" in caplog.text
    assert "16384" in caplog.text
    assert "private" not in caplog.text
    assert inner["description"].endswith("private")


@pytest.mark.parametrize("description", ["", " ", None])
def test_an_empty_description_is_not_an_instruction_to_clear_one(description):
    _, request = bigquery_request(
        "warehouse.update_table",
        {
            "table": "p.d.t",
            "type_system": "iso",
            "description": description,
            "columns": [{"name": "id", "type": "BIGINT", "description": description}],
        },
    )
    assert "description" not in request["table_resource"]
    assert "description" not in request["table_resource"]["schema"]["fields"][0]


def test_a_table_description_alone_does_not_replace_the_schema():
    _, request = bigquery_request(
        "warehouse.update_table", {"table": "p.d.t", "description": "Paid orders"}
    )
    assert request["table_resource"] == {"description": "Paid orders"}


def test_descriptions_reach_the_client_in_a_new_dataset(monkeypatch):
    pytest.importorskip("google.cloud.bigquery")
    from google.api_core.exceptions import NotFound

    fake = Mock()
    fake.get_dataset.side_effect = [
        NotFound("missing"),
        fake.create_dataset.return_value,
    ]
    monkeypatch.setattr(client, "bigquery_client", lambda *args, **kwargs: fake)
    assert not warehouse.schema_exists("p", "d")
    assert warehouse.create_schema("p", "d") == "p.d"
    assert warehouse.schema_exists("p", "d")
    params = {
        "table": "p.d.t",
        "type_system": "iso",
        "columns": [{"name": "amount", "type": "BIGINT", "description": "US cents"}],
    }
    warehouse.create_table(**params, description="Orders")
    created = fake.create_table.call_args.args[0]
    assert created.description == "Orders"
    assert created.schema[0].description == "US cents"
    warehouse.update_table(**params, description="Paid orders")
    updated, fields = fake.update_table.call_args.args
    assert set(fields) == {"description", "schema"}
    assert updated.description == "Paid orders"
    assert updated.schema[0].description == "US cents"


@pytest.mark.parametrize("schema", [{}, {"columns": None}, {"columns": []}])
def test_external_table_infers_its_schema_without_columns(schema):
    _, params = bigquery_request(
        "warehouse.create_table",
        {"table": "p.d.t", "external": {"source_uri_prefix": "gs://b/t"}, **schema},
    )
    assert params["table_resource"] == {
        "type": "EXTERNAL",
        "externalDataConfiguration": {
            "hivePartitioningOptions": {"mode": "AUTO", "sourceUriPrefix": "gs://b/t"},
            "sourceFormat": "PARQUET",
            "sourceUris": ["gs://b/t/*.parquet"],
        },
    }
    assert params["gcp_conn_id"] == "google_cloud_default"


def test_external_table_keeps_explicit_column_descriptions():
    _, params = bigquery_request(
        "warehouse.create_table",
        {
            "table": "p.d.t",
            "external": {"source_uri_prefix": "gs://b/t"},
            "description": "Paid orders",
            "type_system": "iso",
            "columns": [
                {"name": "amount", "type": "BIGINT", "description": "US cents"}
            ],
        },
    )
    resource = params["table_resource"]
    assert resource["description"] == "Paid orders"
    assert resource["schema"]["fields"] == [
        {"name": "amount", "type": "INT64", "description": "US cents"}
    ]
    # Parquet does not allow a schema inside externalDataConfiguration.
    options = resource["externalDataConfiguration"]
    assert "schema" not in options
    assert options["sourceFormat"] == "PARQUET"
    assert options["hivePartitioningOptions"]["mode"] == "AUTO"


def test_load():
    action, params = bigquery_request(
        "warehouse.load",
        {
            "table": "p.d.t",
            "partition": "20240131",
            "source_uris": ["gs://b/t/x=1/*.parquet"],
            "source_format": "parquet",
            "hive_partitioning_prefix": "gs://b/t",
            "columns": COLUMNS,
            "write_mode": "truncate",
            "create_mode": "if_needed",
        },
    )
    assert action == "bigquery.insert_job"
    load = params["configuration"]["load"]
    assert load["destinationTable"]["tableId"] == "t$20240131"
    assert load["sourceFormat"] == "PARQUET"
    assert load["writeDisposition"] == "WRITE_TRUNCATE"
    assert load["createDisposition"] == "CREATE_IF_NEEDED"
    assert load["schema"] == {"fields": COLUMNS}
    assert load["hivePartitioningOptions"] == {
        "mode": "AUTO",
        "sourceUriPrefix": "gs://b/t",
    }


def test_query_and_extract():
    _, params = bigquery_request(
        "warehouse.query",
        {
            "sql": "SELECT 1",
            "destination_table": "p.d.t",
            "write_mode": "append",
            "partitioning": {"type": "DAY", "field": "_ts"},
        },
    )
    query = params["configuration"]["query"]
    assert query["query"] == "SELECT 1"
    assert query["writeDisposition"] == "WRITE_APPEND"
    assert query["timePartitioning"] == {
        "type": "DAY",
        "expirationMs": None,
        "field": "_ts",
    }
    _, params = bigquery_request(
        "warehouse.extract",
        {"table": "p.d.t", "destination_uris": "gs://b/x.csv", "format": "csv"},
    )
    assert params["configuration"]["extract"] == {
        "sourceTable": {"projectId": "p", "datasetId": "d", "tableId": "t"},
        "destinationUris": ["gs://b/x.csv"],
        "destinationFormat": "CSV",
    }


def test_errors():
    with pytest.raises(ValueError, match="Unknown warehouse action"):
        bigquery_request("warehouse.merge", {})
    with pytest.raises(ValueError, match="write_mode must be one of"):
        bigquery_request(
            "warehouse.query", {"sql": "SELECT 1", "write_mode": "WRITE_APPEND"}
        )
    with pytest.raises(ValueError, match="<catalog>.<schema>.<table>"):
        bigquery_request("warehouse.update_table", {"table": "d.t"})


def test_query_into_a_partition():
    _, params = bigquery_request(
        "warehouse.query",
        {
            "sql": "SELECT 1",
            "destination_table": "p.d.t",
            "write_mode": "truncate",
            "partitioning": {"type": "DAY", "field": "_ts"},
            "partition": "20220101",
        },
    )
    query = params["configuration"]["query"]
    assert query["destinationTable"]["tableId"] == "t$20220101"
    assert query["writeDisposition"] == "WRITE_TRUNCATE"


def test_truncate_without_a_partition_warns_that_it_replaces_the_table(caplog):
    caplog.set_level("WARNING")
    bigquery_request(
        "warehouse.query",
        {"sql": "SELECT 1", "destination_table": "p.d.t", "write_mode": "truncate"},
    )
    assert "replaces the whole table p.d.t" in caplog.text
    caplog.clear()
    bigquery_request(
        "warehouse.query",
        {
            "sql": "SELECT 1",
            "destination_table": "p.d.t",
            "write_mode": "truncate",
            "partition": "20220101",
        },
    )
    bigquery_request(
        "warehouse.query",
        {"sql": "SELECT 1", "destination_table": "p.d.t", "write_mode": "append"},
    )
    assert caplog.text == ""


def fields(*columns):
    _, params = bigquery_request(
        "warehouse.create_table",
        {"table": "p.d.t", "columns": list(columns), "type_system": "iso"},
    )
    return params["table_resource"]["schema"]["fields"]


@pytest.mark.parametrize(
    ("iso", "native"),
    [
        ("VARCHAR", {"type": "STRING"}),
        ("CHAR(3)", {"type": "STRING", "maxLength": "3"}),
        ("VARBINARY(8)", {"type": "BYTES", "maxLength": "8"}),
        ("SMALLINT", {"type": "INT64"}),
        ("REAL", {"type": "FLOAT64"}),
        ("TIMESTAMP", {"type": "DATETIME"}),
        ("TIMESTAMP(3) WITH TIME ZONE", {"type": "TIMESTAMP"}),
        ("INTERVAL DAY TO SECOND", {"type": "INTERVAL"}),
        ("GEOGRAPHY", {"type": "GEOGRAPHY"}),
        ("DECIMAL", {"type": "NUMERIC"}),
        ("DECIMAL(10, 2)", {"type": "NUMERIC", "precision": "10", "scale": "2"}),
        ("DECIMAL(38, 10)", {"type": "BIGNUMERIC", "precision": "38", "scale": "10"}),
        ("DECIMAL(30, 0)", {"type": "BIGNUMERIC", "precision": "30", "scale": "0"}),
        ("DECIMAL(76, 38)", {"type": "BIGNUMERIC"}),
    ],
)
def test_iso_types_become_bigquery_fields(iso, native):
    assert fields({"name": "a", "type": iso, "mode": "NULLABLE"}) == [
        {"name": "a", "mode": "NULLABLE", **native}
    ]


def test_nested_fields_and_a_decimal_bigquery_cannot_hold():
    inner = {"name": "x", "type": "BIGINT"}
    assert fields({"name": "r", "type": "ROW", "fields": [inner]}) == [
        {"name": "r", "type": "RECORD", "fields": [{"name": "x", "type": "INT64"}]}
    ]
    with pytest.raises(ValueError, match="Column a: .*BigQuery has no type for"):
        fields({"name": "a", "type": "DECIMAL(60, 10)"})


def load_configuration(columns, **params):
    _, request = bigquery_request(
        "warehouse.load",
        {
            "table": "p.d.t",
            "source_uris": ["gs://b/raw/t/_load_flag=full/*.parquet"],
            "columns": columns,
            "type_system": "iso",
            **params,
        },
    )
    return request["configuration"]


def test_a_load_with_a_schema_sets_no_decimal_target_types():
    # BigQuery: "Cannot specify both decimal target types and schema."
    load = load_configuration([{"name": "a", "type": "DECIMAL(38, 20)"}])["load"]
    assert load["schema"]["fields"][0]["type"] == "BIGNUMERIC"
    assert "decimalTargetTypes" not in load


def test_a_full_load_carries_the_file_column_descriptions():
    # WRITE_TRUNCATE replaces the schema with the one in the load job.
    amount = {"name": "amount", "type": "BIGINT", "description": "US cents"}
    load = load_configuration([amount], write_mode="truncate")["load"]
    assert load["writeDisposition"] == "WRITE_TRUNCATE"
    assert load["schema"]["fields"] == [{**amount, "type": "INT64"}]


def test_json_columns_are_loaded_from_parquet_with_a_query():
    # BigQuery refuses the load job: "Unsupported field type: JSON".
    configuration = load_configuration(
        [{"name": "n", "type": "BIGINT"}, {"name": "doc", "type": "JSON"}],
        partition="20060215",
        write_mode="truncate",
        create_mode="if_needed",
        hive_partitioning_prefix="gs://b/raw/t",
        schema_update_options=["ALLOW_FIELD_ADDITION"],
    )
    assert configuration == {
        "query": {
            "query": "SELECT * REPLACE (PARSE_JSON(`doc`, wide_number_mode => 'round')"
            " AS `doc`) FROM raw_vault_files",
            "useLegacySql": False,
            "destinationTable": {
                "projectId": "p",
                "datasetId": "d",
                "tableId": "t$20060215",
            },
            "createDisposition": "CREATE_IF_NEEDED",
            "writeDisposition": "WRITE_TRUNCATE",
            "timePartitioning": None,
            "tableDefinitions": {
                "raw_vault_files": {
                    "sourceFormat": "PARQUET",
                    "sourceUris": ["gs://b/raw/t/_load_flag=full/*.parquet"],
                    "schema": {
                        "fields": [
                            {"name": "n", "type": "INT64"},
                            {"name": "doc", "type": "STRING"},
                        ]
                    },
                    "hivePartitioningOptions": {
                        "mode": "AUTO",
                        "sourceUriPrefix": "gs://b/raw/t",
                    },
                }
            },
            "schemaUpdateOptions": ["ALLOW_FIELD_ADDITION"],
        }
    }


def test_a_json_load_from_another_format_is_a_load_job():
    columns = [{"name": "doc", "type": "JSON"}]
    assert "load" in load_configuration(columns, source_format="AVRO")


#: BigQuery's two names of one type, and the name the requests use.
SYNONYMS = {
    "INTEGER": "INT64",
    "FLOAT": "FLOAT64",
    "BOOLEAN": "BOOL",
    "STRUCT": "RECORD",
}


@pytest.mark.parametrize("name", [*ISO_TYPES, "GEOGRAPHY"])
def test_a_bigquery_type_comes_back_the_same_from_iso(name):
    """``ISO_TYPES`` and the ISO to BigQuery map are written apart: a type narrower or
    wider than the original on either side shows here."""
    column = {"name": "a", "type": name}
    if name in ("RECORD", "STRUCT"):
        column["fields"] = [{"name": "x", "type": "STRING"}]
    _, params = bigquery_request(
        "warehouse.create_table",
        {"table": "p.d.t", "columns": [column], "type_system": "bigquery"},
    )
    (field,) = params["table_resource"]["schema"]["fields"]
    assert field["type"] == SYNONYMS.get(name, name)
    assert not {"precision", "scale", "maxLength"} & set(field)


@pytest.fixture
def explored(monkeypatch):
    pytest.importorskip("google.cloud.bigquery")
    fake = Mock()
    monkeypatch.setattr(
        warehouse.bigquery, "bigquery_client", lambda *args, **kwargs: fake
    )
    return fake


def test_the_tables_of_the_datasets(explored):
    from google.api_core.exceptions import NotFound

    def listed(dataset):
        if dataset == "p.gone":
            raise NotFound("missing")
        return [Mock(table_id="b"), Mock(table_id="a")]

    explored.list_tables.side_effect = listed
    assert warehouse.tables("p", ["raw", "gone"]) == ["`p.raw.a`", "`p.raw.b`"]


def test_the_columns_of_the_tables(explored):
    from google.cloud.bigquery import SchemaField

    explored.get_table.return_value.schema = [
        SchemaField("id", "INTEGER"),
        SchemaField("tags", "STRING", mode="REPEATED"),
    ]
    found = warehouse.columns(["`p.raw.a`"])
    assert found == {"`p.raw.a`": [("id", "bigint"), ("tags", "varchar array")]}
    explored.get_table.assert_called_once_with("p.raw.a")


def test_the_first_rows_of_a_query(explored):
    plan = Mock(statement_type="SELECT", total_bytes_processed=10)
    job = Mock()
    column = Mock()
    column.name = "id"
    result = MagicMock(schema=[column])
    result.__iter__.return_value = iter([{"id": 1}, {"id": 2}])
    job.result.return_value = result
    explored.create_job.side_effect = [plan, job]
    assert warehouse.read("SELECT 1", 1) == Rows(["id"], [(1,)], True)
    dry, run = (call.args[0] for call in explored.create_job.call_args_list)
    assert dry["dryRun"]
    assert run["query"]["maximumBytesBilled"] == str(warehouse.MOST_BYTES)
    assert job.result.call_args.kwargs == {"max_results": 2}


@pytest.mark.parametrize(
    ("kind", "size", "reason"),
    [
        ("DELETE", 0, "Only a SELECT"),
        ("SELECT", 20 * 1024**3, r"reads 20\.0 GB, and the limit here is 10 GB"),
    ],
)
def test_a_query_that_does_not_run(explored, kind, size, reason):
    plan = Mock(statement_type=kind, total_bytes_processed=size)
    explored.create_job.return_value = plan
    with pytest.raises(ValueError, match=reason):
        warehouse.read("SELECT 1", 1)
    assert explored.create_job.call_count == 1
