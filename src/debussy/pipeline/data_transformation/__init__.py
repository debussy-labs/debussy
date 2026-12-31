"""Data transformation: SQL run on the warehouse, by dbt or by Debussy alone."""

#: Its pipeline types (``debussy.pipeline``).
COMPOSITION_TYPES = {
    "dbt_transformation": (
        "debussy.pipeline.data_transformation.config:ConfigDbtTransformation",
        "debussy.pipeline.data_transformation.composition:DbtTransformationComposition",
    ),
    "data_vault": (
        "debussy.pipeline.data_transformation.modeling.config:ConfigDataVault",
        "debussy.pipeline.data_transformation.composition:SqlTransformationComposition",
    ),
    "dimensional_model": (
        "debussy.pipeline.data_transformation.modeling.config:ConfigDimensionalModel",
        "debussy.pipeline.data_transformation.composition:SqlTransformationComposition",
    ),
    "sql_transformation": (
        "debussy.pipeline.data_transformation.config:ConfigSqlTransformation",
        "debussy.pipeline.data_transformation.composition:SqlTransformationComposition",
    ),
}
