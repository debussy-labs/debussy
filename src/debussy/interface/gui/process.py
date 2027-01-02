"""An operation in a process of its own, as signals of Qt."""

import multiprocessing
import os
import signal
from collections.abc import Mapping
from pathlib import Path

from PySide6.QtCore import QObject, QTimer, Signal

from debussy.core.local import WINDOWS
from debussy.interface.gui import jobs

_POLL_MS = 40
#: dbt has 30 seconds to cancel its queries.
_GRACE_MS = 35_000


class Job(QObject):
    """Runs ``operation``, and tells what its process says.

    One of ``done``, ``failed`` and ``cancelled`` is the last signal.
    """

    asked = Signal(object)  # a Question: call ``reply``
    told = Signal(str)
    logged = Signal(str)
    task = Signal(object)  # (task id, state, seconds, error)
    done = Signal(object)
    failed = Signal(object)  # a Failure
    cancelled = Signal()

    def __init__(
        self,
        operation: jobs.Operation,
        folder: Path | None,
        variables: Mapping[str, str],
        parent: QObject | None = None,
    ) -> None:
        super().__init__(parent)
        # "spawn" on every system: a fork would copy the window.
        context = multiprocessing.get_context("spawn")
        self._connection, theirs = context.Pipe()
        self._process = context.Process(
            target=jobs.work, args=(theirs, operation, folder, dict(variables))
        )
        self._theirs = theirs
        self._stopping = False
        self._timer = QTimer(self, interval=_POLL_MS)
        self._timer.timeout.connect(self._read)

    def start(self) -> None:
        self._process.start()
        # The process has its own: this one would keep the pipe open after it ends.
        self._theirs.close()
        self._timer.start()

    @property
    def running(self) -> bool:
        return self._timer.isActive()

    def reply(self, answer: object) -> None:
        """Answer the question of ``asked``."""
        self._connection.send(answer)

    def cancel(self) -> None:
        """Ask the process to stop, as Ctrl-C does, and stop it if it does not."""
        if not self.running or self._stopping:
            return
        self._stopping = True
        pid = self._process.pid
        if WINDOWS or pid is None:  # Ctrl-C there goes to the app too
            self._process.terminate()
            return
        os.kill(pid, signal.SIGINT)
        QTimer.singleShot(_GRACE_MS, self, self._process.terminate)

    def _read(self) -> None:
        signals = {
            jobs.ASK: self.asked,
            jobs.TOLD: self.told,
            jobs.LOG: self.logged,
            jobs.TASK: self.task,
            jobs.DONE: self.done,
            jobs.FAILED: self.failed,
        }
        # Before the messages: what it sent before it ended is still in the pipe.
        ended = not self._process.is_alive()
        try:
            while self._connection.poll():
                kind, value = self._connection.recv()
                if kind in (jobs.DONE, jobs.FAILED, jobs.CANCELLED):
                    self._end()
                if kind == jobs.CANCELLED:
                    self.cancelled.emit()
                else:
                    signals[kind].emit(value)
                if not self.running or kind == jobs.ASK:
                    return
        except (EOFError, OSError):
            ended = True
        # On Windows the pipe stays open when the process is stopped as it starts.
        if ended:
            self._ended_alone()

    def _ended_alone(self) -> None:
        """The process ended without its last message."""
        self._end()
        if self._stopping:
            self.cancelled.emit()
        else:
            code = self._process.exitcode
            self.failed.emit(
                jobs.Failure(f"The process of the operation ended, with code {code}")
            )

    def _end(self) -> None:
        self._timer.stop()
        self._connection.close()
        self._process.join()
