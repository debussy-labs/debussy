"""The local home: the folder where local runs keep their files.

By default it is ``.debussy/local`` in the current directory; the
``DEBUSSY__LOCAL__HOME`` variable moves it. It holds::

    .debussy/local/
    ├── storage/            # cloud storage with no cloud (debussy run --local)
    ├── warehouse.duckdb    # the DuckDB warehouse
    ├── runs/               # the JSON summary of each debussy run
    └── sources/            # source databases of the examples (sakila.db)

Nothing here creates the folders: whoever writes a file creates its folder.
"""

import os
from pathlib import Path

LOCAL_HOME_VARIABLE = "DEBUSSY__LOCAL__HOME"
DEFAULT_LOCAL_HOME = Path(".debussy/local")


def local_home() -> Path:
    """``$DEBUSSY__LOCAL__HOME``, else ``.debussy/local``."""
    home = os.environ.get(LOCAL_HOME_VARIABLE)
    return Path(os.path.expanduser(home)) if home else DEFAULT_LOCAL_HOME


def local_storage() -> Path:
    """The folder that stands in for cloud storage: ``<home>/storage``."""
    return local_home() / "storage"


def local_warehouse() -> Path:
    """The DuckDB warehouse file: ``<home>/warehouse.duckdb``."""
    return local_home() / "warehouse.duckdb"


def local_runs() -> Path:
    """Where ``debussy run`` writes its summaries: ``<home>/runs``."""
    return local_home() / "runs"
