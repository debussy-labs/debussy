"""What the app does in a process of its own, without Qt.

A process builds one pipeline at a time (ADR-0031), and a run may take long, so each
operation has a process, which ``work`` runs. It sends messages, each a kind and a value,
and gets the answers to the ones of kind ``ASK``.
"""

import logging
import os
import re
import signal
from collections.abc import Mapping
from dataclasses import dataclass, field
from multiprocessing.connection import Connection
from pathlib import Path
from typing import Any

from debussy.application.browser import (
    Database,
    TableName,
    TextRows,
    list_tables,
    read_rows,
)
from debussy.application.connections import try_connection
from debussy.application.errors import (
    USER_ERRORS,
    RequestError,
    error_message,
)
from debussy.application.modeling.diagram import Diagram, source_diagram
from debussy.application.modeling.draft import Draft, read_draft
from debussy.application.modeling.warehouse import warehouse_diagram
from debussy.application.new.dialog import ConnectionNotSet, UnsetConnection
from debussy.application.new.pipeline import NewPipeline, create_pipeline
from debussy.application.new.project import create_project
from debussy.application.pipelines import build_plans, plan_to_dict
from debussy.application.project import use_root
from debussy.application.runs import RunRequest, run
from debussy.interface.gui.forms import labels
from debussy.orchestrator.local import TaskRun

#: The kinds of messages. The last one of a process is ``DONE``, ``FAILED`` or
#: ``CANCELLED``.
ASK, TOLD, LOG, TASK = "ask", "told", "log", "task"
DONE, FAILED, CANCELLED = "done", "failed", "cancelled"

#: What a question of the use cases says to who answers on a terminal.
_ENTER = re.compile(r"\s*\(Enter: (?P<means>[^)]*)\)")


@dataclass(frozen=True)
class Question:
    """Something to ask the user. The answer is a text, or the chosen ``choices``."""

    text: str
    default: str = ""
    choices: tuple[str, ...] = ()
    #: Whether the answer has to be one of ``choices``, or some of them.
    only_choices: bool = False
    several: bool = False
    required: bool = False
    #: What an empty answer means.
    when_empty: str = ""


@dataclass(frozen=True)
class Failure:
    """Why an operation could not be done."""

    message: str
    #: The connection to set, when it is the reason.
    unset: UnsetConnection | None = None


class RemoteDialog:
    """The ``Dialog`` of a use case, whose questions the window answers."""

    no_input = False

    def __init__(self, connection: Connection) -> None:
        self._connection = connection

    def _ask(self, question: Question) -> Any:
        self._connection.send((ASK, question))
        return self._connection.recv()

    def answer(self, text: str, default: str, choices: tuple[str, ...] = ()) -> str:
        found = _ENTER.search(text)
        question = Question(
            _ENTER.sub("", text).strip(),
            default,
            choices,
            when_empty=found["means"] if found else "",
        )
        return self._ask(question).strip() or default

    def choose(
        self, text: str, default: str, choices: tuple[str, ...], shown: bool = True
    ) -> str:
        return self._ask(Question(text, default, choices, only_choices=True))

    def several(self, text: str, names: list[str]) -> list[str]:
        return self._ask(Question(text, choices=tuple(names), several=True))

    def require(self, text: str, *fields: str) -> str:
        return self._ask(Question(text, required=True)).strip()

    def tell(self, text: str) -> None:
        self._connection.send((TOLD, text))

    warn = tell

    def connection_not_set(self, unset: UnsetConnection) -> None:
        self.tell(
            f"The connection {unset.connection} is not set: set it in Connections "
            "before a run."
        )


@dataclass(frozen=True)
class CreateProject:
    """Create the project ``folder``."""

    folder: Path
    answers: Mapping[str, str]

    def do(self, connection: Connection) -> list[Path]:
        return create_project(self.folder, dict(self.answers), RemoteDialog(connection))


@dataclass(frozen=True)
class CreatePipeline:
    """Write a pipeline in the project."""

    given: NewPipeline

    def do(self, connection: Connection) -> Path:
        created = create_pipeline(self.given, RemoteDialog(connection))
        return created.pipeline


@dataclass(frozen=True)
class Reading:
    """What a pipeline is."""

    #: Its plans, as data.
    plans: list[dict]
    #: The model that it declares, when it does.
    model: Draft | None = None


@dataclass(frozen=True)
class ReadPipeline:
    """Build the plans of a pipeline, and read its model."""

    pipeline: Path

    def do(self, connection: Connection) -> Reading:
        plans = [
            {**plan_to_dict(plan), "start_date": plan.dag_kwargs.get("start_date")}
            for plan in build_plans(str(self.pipeline), None)
        ]
        return Reading(plans, read_draft(self.pipeline))


@dataclass(frozen=True)
class RunPipeline:
    """Run a pipeline, and say how each workflow of it ended."""

    request: RunRequest

    def do(self, connection: Connection) -> dict[str, str | None]:
        """Each workflow -> why it failed, or ``None``."""

        def on_task(task_id: str, task_run: TaskRun | None) -> None:
            state = ("running", None, None)
            if task_run is not None:
                state = (task_run.state.value, task_run.duration, task_run.error)
            connection.send((TASK, (task_id, *state)))

        found = {}
        for outcome in run(self.request, on_task):
            reasons = [f"{task.task_id}: {task.error}" for task in outcome.failed]
            failed = outcome.not_runnable or "\n".join(reasons)
            found[outcome.id] = None if outcome.ok else failed or "The run failed"
        return found


@dataclass(frozen=True)
class ListTables:
    """The tables of a database."""

    database: Database

    def do(self, connection: Connection) -> list[TableName]:
        return list_tables(self.database)


@dataclass(frozen=True)
class ReadRows:
    """The first rows of a query."""

    database: Database
    sql: str

    def do(self, connection: Connection) -> TextRows:
        return read_rows(self.database, self.sql)


@dataclass(frozen=True)
class DrawSource:
    """The diagram of the tables of a database whose names have ``containing``."""

    database: Database
    containing: str = ""
    #: The layers of the warehouse to leave out.
    without: frozenset[str] = frozenset()

    def do(self, connection: Connection) -> Diagram:
        if not self.database.connection:
            return warehouse_diagram(self.containing, self.without)
        return source_diagram(self.database, self.containing)


@dataclass(frozen=True)
class TryConnection:
    """Connect to a database, and count its tables."""

    name: str
    #: They have the password, which an error of this class would show.
    settings: dict = field(repr=False)

    def do(self, connection: Connection) -> int:
        return try_connection(self.name, self.settings)


Operation = (
    CreateProject
    | CreatePipeline
    | ReadPipeline
    | RunPipeline
    | ListTables
    | ReadRows
    | DrawSource
    | TryConnection
)


class _LogHandler(logging.Handler):
    """Sends the log to the window."""

    def __init__(self, connection: Connection) -> None:
        super().__init__(logging.INFO)
        self._connection = connection
        self.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))

    def emit(self, record: logging.LogRecord) -> None:
        self._connection.send((LOG, self.format(record)))


def _failure(error: Exception) -> Failure:
    if isinstance(error, RequestError):
        names = labels()
        return Failure(error.with_names(lambda field: names.get(field, field)))
    if isinstance(error, ConnectionNotSet):
        return Failure(str(error), unset=error.unset)
    if isinstance(error, USER_ERRORS):
        return Failure(error_message(error))
    logging.getLogger(__name__).error("The operation failed", exc_info=error)
    return Failure(f"{type(error).__name__}: {error}")


def work(
    connection: Connection,
    operation: Operation,
    folder: Path | None,
    variables: Mapping[str, str],
) -> None:
    """Do ``operation`` in the project ``folder``, with the connections of the window."""
    # An app that a script starts in the background ignores Ctrl-C, and so would this.
    signal.signal(signal.SIGINT, signal.default_int_handler)
    handler = _LogHandler(connection)
    logger = logging.getLogger()
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    os.environ.update(variables)
    try:
        if folder is not None:
            os.chdir(folder)
            use_root(str(folder))
        connection.send((DONE, operation.do(connection)))
    except KeyboardInterrupt:
        connection.send((CANCELLED, None))
    except Exception as error:  # a source, a cloud or a bug: the window shows it
        connection.send((FAILED, _failure(error)))
    finally:
        logger.removeHandler(handler)
        connection.close()
