"""Data ingestion: from a source to the raw layer of the warehouse."""

#: Its pipeline types (``debussy.pipeline``).
COMPOSITION_TYPES = {
    "bigquery_ingestion": (
        "debussy.pipeline.data_ingestion.config.bigquery:ConfigBigQueryDataIngestion",
        "debussy.pipeline.data_ingestion.composition.bigquery_ingestion"
        ":BigQueryIngestionComposition",
    ),
    "rdbms_ingestion": (
        "debussy.pipeline.data_ingestion.config.rdbms:ConfigRdbmsDataIngestion",
        "debussy.pipeline.data_ingestion.composition.rdbms_ingestion"
        ":RdbmsIngestionComposition",
    ),
}
