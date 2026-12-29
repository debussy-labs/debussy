"""Data generation: synthetic data written to a database, a source to test with."""

#: Its pipeline types (``debussy.pipeline``).
COMPOSITION_TYPES = {
    "synthetic_to_rdbms": (
        "debussy.pipeline.data_generation.config:ConfigSyntheticToRdbms",
        "debussy.pipeline.data_generation.composition:SyntheticToRdbmsComposition",
    ),
}
