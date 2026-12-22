"""Reverse ETL: from the warehouse to a database or to storage."""

#: Its pipeline types (``debussy.pipeline``).
COMPOSITION_TYPES = {
    "reverse_etl_warehouse_to_rdbms": (
        "debussy.pipeline.reverse_etl.config:ConfigReverseEtl",
        "debussy.pipeline.reverse_etl.composition.warehouse_to_rdbms"
        ":ReverseEtlWarehouseToRdbmsComposition",
    ),
    "reverse_etl_warehouse_to_storage": (
        "debussy.pipeline.reverse_etl.config:ConfigReverseEtl",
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
