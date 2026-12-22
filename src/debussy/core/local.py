"""The local home: the folder where local runs keep their files.

By default it is ``.debussy/local`` in the current directory; the
``DEBUSSY__LOCAL__HOME`` variable moves it. It holds::

    .debussy/local/
    ├── data/               # the data of local runs
    │   ├── storage/        # cloud storage with no cloud (debussy run --local)
    │   ├── warehouse.duckdb  # the local warehouse (debussy.provider.cloud.nocloud)
    │   └── sources/        # source databases of the examples (sakila.db)
    └── runs/               # the JSON summary of each debussy run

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


def local_data() -> Path:
    """The data of local runs: ``<home>/data``."""
    return local_home() / "data"


def local_storage() -> Path:
    """The folder that stands in for cloud storage: ``<home>/data/storage``."""
    return local_data() / "storage"


def local_runs() -> Path:
    """Where ``debussy run`` writes its summaries: ``<home>/runs``."""
    return local_home() / "runs"
