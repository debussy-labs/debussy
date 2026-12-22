"""Data transformation: SQL models run on the warehouse."""

#: Its pipeline types (``debussy.pipeline``).
COMPOSITION_TYPES = {
    "dbt_transformation": (
        "debussy.pipeline.data_transformation.config:ConfigTransformComposition",
        "debussy.pipeline.data_transformation.composition:DbtTransformationComposition",
    ),
}
