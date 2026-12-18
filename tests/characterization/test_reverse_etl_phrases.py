"""Characterize the query and export phrases shared by reverse ETL destinations."""

from types import SimpleNamespace

import inject
import pytest

from debussy.core.config.composition import ConfigComposition
from debussy.core.contracts.actions import warehouse
from debussy.core.contracts.workflow import PWorkflowService
from debussy.pipeline.reverse_etl.composition.warehouse_to_rdbms import (
    ReverseEtlWarehouseToRdbmsComposition,
)
from debussy.pipeline.reverse_etl.composition.warehouse_to_storage import (
    ReverseEtlWarehouseToStorageComposition,
)
from debussy.pipeline.reverse_etl.movement_parameters import CsvFile


@pytest.fixture(
    params=[
        ReverseEtlWarehouseToRdbmsComposition,
        ReverseEtlWarehouseToStorageComposition,
    ]
)
def composition(request):
    config = SimpleNamespace(
        name="snapshot",
        environment=SimpleNamespace(catalog="demo", temp_dataset="temp"),
    )

    def bind(binder):
        binder.bind(ConfigComposition, config)
        binder.bind(PWorkflowService, object())

    inject.clear_and_configure(bind)
    try:
        yield request.param()
    finally:
        inject.clear()


@pytest.mark.parametrize(
    ("partition_type", "stamp"), [("DAY", "%Y%m%d"), ("HOUR", "%Y%m%d%H")]
)
def test_reverse_etl_query_replaces_the_logical_date_partition(
    composition, partition_type, stamp
):
    phrase = composition.data_warehouse_raw_to_reverse_etl_phrase(
        partition_type, "event_time", "warehouse_test"
    ).setup("SELECT 1", "demo.reverse_etl.snapshot")
    (motif,) = phrase.motifs
    (task,) = motif.tasks()

    assert task.name == "query_to_reverse_etl_table"
    assert task.action == warehouse.QUERY
    assert task.params["write_mode"] == "truncate"
    assert task.params["create_mode"] == "if_needed"
    assert task.params["partition"] == "{{ logical_date.strftime('" + stamp + "') }}"
    assert task.params["partitioning"]["type"] == partition_type
    assert task.params["partitioning"]["field"] == "event_time"
    assert task.params["connection_id"] == "warehouse_test"
    assert "partition" in task.templated


def test_reverse_etl_export_uses_the_temporary_table_and_output_options(composition):
    output = CsvFile(
        format="CSV", file_name="snapshot.csv", field_delimiter="|", print_header=False
    )
    target = "gs://snapshot-bucket/exports/snapshot.csv"
    phrase = composition.data_warehouse_reverse_etl_to_storage_phrase(
        output, "warehouse_test"
    ).setup(SimpleNamespace(name="table"), "SELECT 2", target)
    assert phrase.name == "DataWarehouseReverseEtlToTempToStoragePhrase"
    query_motif, export_motif = phrase.motifs
    (query,) = query_motif.tasks()
    (export,) = export_motif.tasks()

    assert (query.name, export.name) == (
        "reverse_etl_table_to_temp_table",
        "export_temp_table_to_storage",
    )
    assert (query.action, export.action) == (warehouse.QUERY, warehouse.EXTRACT)
    assert query.params["write_mode"] == "truncate"
    assert (
        query.params["destination_table"]
        == export.params["table"]
        == "demo.temp.snapshot_table"
    )
    assert (
        query.params["connection_id"]
        == export.params["connection_id"]
        == "warehouse_test"
    )
    assert export.params["destination_uris"] == [target]
    assert (
        export.params["format"],
        export.params["field_delimiter"],
        export.params["print_header"],
    ) == ("CSV", "|", False)
