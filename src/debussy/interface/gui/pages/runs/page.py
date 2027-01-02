"""The list of the runs, and the views of the one that the user chose."""

from collections.abc import Collection
from pathlib import Path

from PySide6.QtCore import QSize, Qt, QTimer, Signal
from PySide6.QtGui import QColor, QIcon, QPainter, QPixmap
from PySide6.QtWidgets import (
    QHBoxLayout,
    QLabel,
    QListWidget,
    QListWidgetItem,
    QPushButton,
    QSplitter,
    QStackedWidget,
    QTabWidget,
    QVBoxLayout,
    QWidget,
)

from debussy.application.history import SavedRun, read_run, saved_runs, stopped_at
from debussy.application.runs import log_of
from debussy.interface.gui.pages.runs import words
from debussy.interface.gui.pages.runs.log import LogView
from debussy.interface.gui.pages.runs.summary import Summary
from debussy.interface.gui.pages.runs.timeline import Timeline
from debussy.interface.gui.widgets import Problem, plain_text, title_label

_COLORS = {
    "success": "#2c8a57",
    "failed": "#c8372d",
    "cancelled": "#c77f1a",
    "running": "#8d99a6",
}
_LIVE = "#3c78c3"
#: A run may write many lines in a moment.
_LOG_MS = 200


def _dot(color: str) -> QIcon:
    picture = QPixmap(20, 20)
    picture.fill(Qt.GlobalColor.transparent)
    painter = QPainter(picture)
    painter.setRenderHint(QPainter.RenderHint.Antialiasing)
    painter.setBrush(QColor(color))
    painter.setPen(Qt.PenStyle.NoPen)
    painter.drawEllipse(5, 5, 10, 10)
    painter.end()
    return QIcon(picture)


class RunsPage(QWidget):
    """The runs of some workflows. ``follow`` shows one that the window started."""

    #: Run it again over the same data, and go on from where it stopped: a ``SavedRun``.
    again = Signal(object)
    resumed = Signal(object)

    def __init__(self) -> None:
        super().__init__()
        self._project: Path | None = None
        self._workflows: Collection[str] = ()
        self.runs: list[SavedRun] = []
        #: The runs that there were before the window started one, or ``None``.
        self._before: set[Path] | None = None
        self._busy = False
        self.names = QListWidget()
        self.names.setIconSize(QSize(14, 14))
        self.names.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        self.names.currentRowChanged.connect(lambda _: self._show())
        self.state = title_label("", 1)
        self.dates = QLabel()
        self.problem = Problem()
        self.again_button = QPushButton("Run again")
        self.again_button.setToolTip("Run it over the same data, from the start")
        self.again_button.clicked.connect(lambda: self.again.emit(self.chosen()))
        self.resume_button = QPushButton()
        self.resume_button.setToolTip("Keep what worked, and run the rest")
        self.resume_button.clicked.connect(lambda: self.resumed.emit(self.chosen()))
        self.summary, self.timeline, self.log = Summary(), Timeline(), LogView()
        self.tabs = QTabWidget()
        for widget, title in (
            (self.summary, "Summary"),
            (self.timeline, "Timeline"),
            (self.log, "Log"),
        ):
            self.tabs.addTab(widget, title)
        header = QHBoxLayout()
        header.addWidget(self.state)
        header.addWidget(self.dates, stretch=1)
        header.addWidget(self.resume_button)
        header.addWidget(self.again_button)
        details = QWidget()
        column = QVBoxLayout(details)
        column.addLayout(header)
        column.addWidget(self.problem)
        column.addWidget(self.tabs, stretch=1)
        split = QSplitter()
        split.addWidget(self.names)
        split.addWidget(details)
        split.setStretchFactor(1, 1)
        split.setSizes([210, 700])
        self.nothing = plain_text("This pipeline has not run on this machine yet.")
        self.nothing.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.pages = QStackedWidget()
        self.pages.addWidget(self.nothing)
        self.pages.addWidget(split)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addWidget(self.pages)
        self._timer = QTimer(self, interval=_LOG_MS, singleShot=True)
        self._timer.timeout.connect(self.log.read_more)

    def show_runs(self, project: Path | None, workflows: Collection[str]) -> None:
        """Show the runs of ``workflows`` of the project, the newest first."""
        self._project, self._workflows = project, workflows
        self._before = None
        self._list()

    def chosen(self) -> SavedRun | None:
        row = self.names.currentRow()
        return self.runs[row] if 0 <= row < len(self.runs) else None

    # -- the run of the window ----------------------------------------------
    def follow(self) -> None:
        """Show the run that the window starts now, as it goes."""
        self._before = {run.summary for run in self.runs}

    def _is_live(self, run: SavedRun) -> bool:
        """Whether the window is running it. Another program may run others."""
        return (
            self._before is not None
            and run.summary not in self._before
            and run.result.ended_at is None
        )

    def went_on(self) -> None:
        """A task of the run started or ended."""
        for row, run in enumerate(self.runs):
            if self._is_live(run):
                new = read_run(run.summary)
                if new is None or new.result.ended_at is not None:
                    break
                self.runs[row] = new
                self._write(self.names.item(row), new)
                if row == self.names.currentRow():
                    self._show_result(new)
                return
        self._list(newest=True)

    def logged(self) -> None:
        """The run wrote to its log."""
        if self._before is not None and not self._timer.isActive():
            self._timer.start()

    def ended(self) -> None:
        """The run of the window ended, in some way."""
        if self._before is not None:
            self._before = None
            self._list()

    def set_busy(self, busy: bool) -> None:
        self._busy = busy
        self._enable()

    # -- the list -----------------------------------------------------------
    def _list(self, newest: bool = False) -> None:
        """Read the runs again, and keep the one that shows, unless a new one began."""
        shown = self.chosen()
        found = saved_runs(self._project, self._workflows) if self._project else []
        is_new = newest and bool(found) and self._is_live(found[0])
        self.runs = found
        self.names.blockSignals(True)
        self.names.clear()
        for run in found:
            self._write(QListWidgetItem(self.names), run)
        paths = [run.summary for run in found]
        row = paths.index(shown.summary) if shown and shown.summary in paths else 0
        self.names.setCurrentRow(0 if is_new else row)
        self.names.blockSignals(False)
        self.pages.setCurrentIndex(1 if found else 0)
        self._show()

    def _write(self, item: QListWidgetItem, run: SavedRun) -> None:
        live = self._is_live(run)
        started = run.result.started_at
        title = words.moment(started) if started else run.result.run_id
        item.setText("\n".join([title, *words.about(run.result, live)]))
        item.setIcon(_dot(_LIVE if live else _COLORS[run.result.state]))

    # -- the run ------------------------------------------------------------
    def _show(self) -> None:
        run = self.chosen()
        if run is None:
            self.log.show_file(None)
            self._enable()
            return
        self._show_result(run)
        self.log.show_file(log_of(run.summary))

    def _show_result(self, run: SavedRun) -> None:
        result, live = run.result, self._is_live(run)
        self.state.setText("Running" if live else words.STATES[result.state])
        data = result.context.data_interval_start or result.context.logical_date
        begin, end = result.started_at, result.ended_at
        times = f"{words.moment(begin)}" if begin else ""
        if end:
            times += f" to {end.astimezone():%H:%M}"
        self.dates.setText(f"{times} · data of {data.day} {data:%b %Y}")
        task = stopped_at(result)
        reason = ""
        if task is not None and not live:
            reason = f"{words.place(task)}. {task.error or 'The run ended there.'}"
        self.problem.say(reason)
        earlier = self.runs[self.names.currentRow() + 1 :]
        last = next((r.result for r in earlier if r.result.state == "success"), None)
        self.summary.show_run(result, last)
        self.timeline.show_run(result)
        self._enable()

    def _enable(self) -> None:
        run = self.chosen()
        free = run is not None and not self._busy
        stopped = (
            run is not None and run.result.state != "success" and not self._is_live(run)
        )
        self.again_button.setEnabled(free)
        failed = run is not None and run.result.state == "failed"
        where = "from the step that failed" if failed else "from where it stopped"
        self.resume_button.setText(f"Continue {where}")
        self.resume_button.setVisible(stopped)
        self.resume_button.setEnabled(free and stopped)
