"""Data transformation: SQL run on the warehouse, by dbt or by Debussy alone."""

#: Its pipeline types (``debussy.pipeline``).
COMPOSITION_TYPES = {
    "dbt_transformation": (
        "debussy.pipeline.data_transformation.config:ConfigDbtTransformation",
        "debussy.pipeline.data_transformation.composition:DbtTransformationComposition",
    ),
    "sql_transformation": (
        "debussy.pipeline.data_transformation.config:ConfigSqlTransformation",
        "debussy.pipeline.data_transformation.composition:SqlTransformationComposition",
    ),
}
