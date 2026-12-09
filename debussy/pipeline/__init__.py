"""The pipeline types Debussy ships, one package each.

``COMPOSITION_TYPES`` maps the ``composition_type`` of a pipeline YAML to its
config and composition classes. The loader (``debussy.core.config.loading``)
imports them only when it loads a pipeline of that type.
"""

#: composition_type -> (config class, composition class), as
#: ``"module:attribute"`` import paths. A composition class has an
#: ``auto_play()`` method that builds its workflow.
COMPOSITION_TYPES: dict[str, tuple[str, str]] = {
    "bigquery_ingestion": (
        "debussy.pipeline.data_ingestion.config.bigquery_data_ingestion"
        ":ConfigBigQueryDataIngestion",
        "debussy.pipeline.data_ingestion.composition.bigquery_ingestion"
        ":BigQueryIngestionComposition",
    ),
    "rdbms_ingestion": (
        "debussy.pipeline.data_ingestion.config.rdbms_data_ingestion"
        ":ConfigRdbmsDataIngestion",
        "debussy.pipeline.data_ingestion.composition.rdbms_ingestion"
        ":RdbmsIngestionComposition",
    ),
    "dbt_transformation": (
        "debussy.pipeline.data_transformation.config.transform"
        ":ConfigTransformComposition",
        "debussy.pipeline.data_transformation.composition.dbt_transformation"
        ":DbtTransformationComposition",
    ),
    "reverse_etl_warehouse_to_rdbms": (
        "debussy.pipeline.reverse_etl.config.reverse_etl:ConfigReverseEtl",
        "debussy.pipeline.reverse_etl.composition.warehouse_to_rdbms:ReverseEtlWarehouseToRdbmsComposition",
    ),
    "reverse_etl_warehouse_to_storage": (
        "debussy.pipeline.reverse_etl.config.reverse_etl:ConfigReverseEtl",
        "debussy.pipeline.reverse_etl.composition.warehouse_to_storage"
        ":ReverseEtlWarehouseToStorageComposition",
    ),
}

#: Composition types of Debussy 1.x renamed in 2.0 -> their new name.
RENAMED_COMPOSITION_TYPES = {
    "reverse_etl_bigquery_to_mysql": "reverse_etl_warehouse_to_rdbms",
    "reverse_etl_bigquery_to_rdbms": "reverse_etl_warehouse_to_rdbms",
    "reverse_etl_bigquery_to_storage": "reverse_etl_warehouse_to_storage",
}
