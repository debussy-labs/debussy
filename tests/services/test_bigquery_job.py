"""BigQuery load job configurations."""

import pytest

from debussy.core.service.lakehouse.bigquery_job import BigQueryJobMixin

HIVE = {"mode": "AUTO", "sourceUriPrefix": "gs://raw/t/"}


def hive_options(options):
    configuration = BigQueryJobMixin().load_configuration(
        "p.raw.t", "gs://raw/t/*", "PARQUET", hive_partitioning_options=options
    )
    return configuration["load"]["hivePartitioningOptions"]


def test_hive_partitioning_options_as_a_dict():
    assert hive_options(HIVE) == HIVE
    assert hive_options(None) is None


def test_hive_partitioning_options_from_the_client_library():
    external_config = pytest.importorskip("google.cloud.bigquery.external_config")
    options = external_config.HivePartitioningOptions()
    options.mode = "AUTO"
    options.source_uri_prefix = "gs://raw/t/"
    assert hive_options(options) == HIVE
