"""A new project: a folder with everything a first pipeline needs."""

from pathlib import Path

from debussy.application.environment import new_environment
from debussy.application.errors import ApplicationError, FolderInTheWay
from debussy.application.new.dialog import Dialog
from debussy.application.project import shown_path
from debussy.core.config.environment import ConfigEnvironment, scaffold
from debussy.core.local import ENVIRONMENT_FILE_NAMES

PIPELINES_FOLDER = "pipelines"
DAGS_FILE = Path("dags/debussy_dags.py")
#: The key of the question about the orchestrator.
AIRFLOW_KEY = "airflow"
_YES_NO = ("yes", "no")
_IGNORED = ".debussy/"

_DAGS = '''\
"""Airflow DAGs of the project: one per pipeline YAML file in ``pipelines/``.

Point Airflow's DAGs folder here, with the rest of the project next to it.
"""

from pathlib import Path

from debussy.orchestrator.airflow import load_dags

PROJECT = Path(__file__).resolve().parents[1]

load_dags(
    globals(),
    pipelines_dir=str(PROJECT / "pipelines"),
    environment_file=str(PROJECT / "{environment}"),
)
'''

_README = """\
# {name}

A [Debussy](https://github.com/debussy-labs/debussy) project.

- `{environment}`: where each layer of data lives, on which warehouse and cloud.
- `pipelines/`: one folder per pipeline.
{airflow}- `.debussy/`: what local runs write. It is not versioned.

## Next steps

Check the environment's buckets and schemas, and create the missing ones:

```bash
debussy env check
debussy env create
```

Create a pipeline from the tables of a source database. Its connection is an environment
variable, never a file of the project:

```bash
export DEBUSSY__CONNECTION__MY_SOURCE='{{"type": "mysql", "host": "...", "user": "...", "password": "...", "database": "..."}}'
debussy new pipeline my_pipeline --source my_source
```

In PowerShell, on Windows, a variable is set with `$env:NAME = '...'`.

Then check it and run it on this machine:

```bash
debussy validate pipelines/my_pipeline/composition.yaml
debussy run pipelines/my_pipeline/composition.yaml --logical-date 2026-01-01 --data-interval-end 2026-01-02
```

When the source changes, compare its columns with the table definitions:

```bash
debussy schema check pipelines/my_pipeline/composition.yaml
```
"""
_README_AIRFLOW = "- `dags/`: the file that gives Airflow one DAG per pipeline.\n"


def _gitignore(file: Path) -> str:
    """The text of ``file``, with the local home ignored."""
    text = file.read_text(encoding="utf-8") if file.is_file() else ""
    if _IGNORED in text.splitlines():
        return text
    return f"{text.rstrip()}\n{_IGNORED}\n".lstrip()


def _environment_file(folder: Path) -> Path | None:
    """The environment file in ``folder``, as ``debussy init`` leaves it."""
    files = (folder / name for name in ENVIRONMENT_FILE_NAMES)
    return next((file for file in files if file.is_file()), None)


def _has_other_files(folder: Path) -> bool:
    """Whether ``folder`` has more than an environment file."""
    return any(item.name not in ENVIRONMENT_FILE_NAMES for item in folder.iterdir())


def choose_folder(dialog: Dialog) -> Path:
    """The folder of a new project, from its name.

    Where there is only an environment file, the project is for that folder.
    """
    here = Path()
    if _environment_file(here) and not _has_other_files(here):
        return Path(dialog.answer("Folder", "."))
    name = dialog.require("Project name", "folder")
    return Path(dialog.answer("Folder", f"./{name}"))


def _environment_to_use(folder: Path, dialog: Dialog) -> Path | None:
    """The environment file that the user has, in ``folder`` or here, if they want it."""
    found = _environment_file(folder) or _environment_file(Path())
    if found is None:
        return None
    name = ConfigEnvironment.load_from_file(str(found)).name
    text = f"Use the environment {name} of {shown_path(found)}"
    return found if dialog.choose(text, "yes", _YES_NO) == "yes" else None


def create_project(
    folder: Path, given: scaffold.Answers, dialog: Dialog, overwrite: bool = False
) -> list[Path]:
    """Create the project ``folder``, and return the files written.

    The ``given`` answers, by the keys of the questions, are not asked. Without an answer
    about the environment, it may be the one that the user has already, which is copied
    when it is in another folder. A folder that has other files is refused, unless
    ``overwrite``.
    """
    if folder.exists() and not folder.is_dir():
        raise ApplicationError(f"{folder} is not a folder")
    if folder.is_dir() and _has_other_files(folder) and not overwrite:
        raise FolderInTheWay(f"{folder} is not empty")
    only_airflow = set(given) <= {AIRFLOW_KEY}
    existing = _environment_to_use(folder, dialog) if only_airflow else None
    in_the_way = _environment_file(folder)
    if in_the_way and in_the_way != existing and not overwrite:
        raise FolderInTheWay(f"{folder} has an {in_the_way.name}")

    def ask(question: scaffold.Question, default: str) -> str:
        return dialog.answer(question.text, default, question.choices)

    if existing is None:
        environment = scaffold.render_environment(
            new_environment(given, ask, extra=(AIRFLOW_KEY,))
        )
    else:
        environment = existing.read_text(encoding="utf-8")
    airflow = given.get(AIRFLOW_KEY) or dialog.choose(
        "Run the pipelines on Airflow", "no", _YES_NO
    )
    if airflow not in _YES_NO:
        raise ApplicationError(f"{AIRFLOW_KEY}: {airflow!r} is not one of yes, no")

    files = {}
    if existing is not None and existing == in_the_way:
        environment_file = existing
    else:
        environment_file = folder / ENVIRONMENT_FILE_NAMES[0]
        files[environment_file] = environment
    if airflow == "yes":
        files[folder / DAGS_FILE] = _DAGS.format(environment=environment_file.name)
    files[folder / ".gitignore"] = _gitignore(folder / ".gitignore")
    readme = folder / "README.md"
    if not readme.exists():
        files[readme] = _README.format(
            name=folder.resolve().name,
            environment=environment_file.name,
            airflow=_README_AIRFLOW if airflow == "yes" else "",
        )
    (folder / PIPELINES_FOLDER).mkdir(parents=True, exist_ok=True)
    for file, text in files.items():
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text, encoding="utf-8")
    ConfigEnvironment.load_from_file(str(environment_file))
    return list(files)
