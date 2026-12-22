"""The warehouse actions on BigQuery: neutral params -> BigQuery requests."""

import pytest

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


def test_external_table():
    _, params = bigquery_request(
        "warehouse.create_table",
        {"table": "p.d.t", "external": {"source_uri_prefix": "gs://b/t"}},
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
