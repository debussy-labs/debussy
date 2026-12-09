"""``debussy init`` with no cloud: buckets are folders in the local home and
the warehouse is a DuckDB file (``debussy.core.config.environment_init``)."""

from debussy.core.config.environment_init import Answers
from debussy.core.local import local_storage

#: The warehouse the init proposes.
WAREHOUSE = "duckdb"

#: The engines this provider runs (Spark with the local runner).
ENGINES = ("spark",)

#: Nothing to ask beyond the layers.
QUESTIONS = ()


def base(answers: Answers) -> str:
    """The default base location of the buckets: the local storage folder."""
    return str(local_storage())


def provider(answers: Answers) -> None:
    """No entry in ``providers``."""
    return None
