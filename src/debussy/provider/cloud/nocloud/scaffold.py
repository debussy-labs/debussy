"""The no-cloud part of a new environment file (``debussy init``).

Buckets are folders in the local home and the warehouse is a DuckDB file
(``debussy.core.config.environment.scaffold``).
"""

from debussy.core.config.environment.scaffold import Answers
from debussy.core.local import DEFAULT_LOCAL_HOME

#: The warehouse the scaffold proposes.
WAREHOUSE = "duckdb"

#: The engines this provider runs (Spark with the local runner).
ENGINES = ("spark",)

#: Nothing to ask beyond the layers.
QUESTIONS = ()


def base(answers: Answers) -> str:
    """The default base location of the buckets: the storage folder of the local home.

    It is written as ``.debussy/local``, which the environment reads as the local home,
    wherever it is (``debussy.core.local.in_local_home``).
    """
    return (DEFAULT_LOCAL_HOME / "data" / "storage").as_posix()


def provider(answers: Answers) -> None:
    """No ``platform``: no cloud."""
    return None
