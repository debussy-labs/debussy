"""The window of the app: a project, its pipelines, and the one that is open."""

import datetime as dt
from pathlib import Path

from PySide6.QtCore import QSize, Qt
from PySide6.QtGui import QFontDatabase
from PySide6.QtWidgets import (
    QFileDialog,
    QLabel,
    QListWidget,
    QListWidgetItem,
    QMainWindow,
    QMessageBox,
    QPlainTextEdit,
    QSplitter,
    QTableWidget,
    QTableWidgetItem,
    QTabWidget,
    QVBoxLayout,
    QWidget,
)

from debussy.application.new.project import PIPELINES_FOLDER
from debussy.application.runs import RunRequest
from debussy.core.config.loading import composition_type_of
from debussy.core.local import ENVIRONMENT_FILE_NAMES
from debussy.interface.gui import jobs
from debussy.interface.gui.canvas import STATES, Canvas
from debussy.interface.gui.connections import Connections
from debussy.interface.gui.dialogs import (
    ConnectionDialog,
    NewPipelineDialog,
    NewProjectDialog,
    RunDialog,
)
from debussy.interface.gui.flow import Flow, flow
from debussy.interface.gui.forms import forms
from debussy.interface.gui.process import Job
from debussy.interface.gui.widgets import Choices

_FILE = Qt.ItemDataRole.UserRole
_COLUMNS = ("Movement", "Step", "State", "Seconds", "Error")


def project_pipelines(project: Path) -> dict[Path, str]:
    """The pipeline files of the project -> their types."""
    found = {}
    for path in sorted((project / PIPELINES_FOLDER).rglob("*")):
        kind = composition_type_of(path)
        if kind:
            found[path] = kind
    return found


def _name(path: Path, project: Path) -> str:
    """The name of a pipeline in the project: its folder's, or its file's."""
    folder = path.parent.relative_to(project / PIPELINES_FOLDER).as_posix()
    return folder if path.stem == "composition" else f"{folder}/{path.stem}"


class Window(QMainWindow):
    def __init__(self) -> None:
        super().__init__()
        self.setWindowTitle("Debussy (experimental)")
        self.resize(1200, 720)
        self.project: Path | None = None
        self.connections = Connections()
        self.job: Job | None = None
        #: The plans of the pipeline that shows, as data.
        self.plans: list[dict] = []
        self._flow: Flow | None = None
        #: Task -> its row in the steps.
        self._rows: dict[str, int] = {}
        self.states: dict[str, str] = {}
        self._titles = {form.type: form.title for form in forms()}
        self._add_actions()
        self._add_parts()
        self._show_none()

    def _add_actions(self) -> None:
        bar = self.addToolBar("Actions")
        bar.setMovable(False)
        bar.setIconSize(QSize(0, 0))
        self.actions_by_name = {}
        for name, slot in (
            ("New project", self.new_project),
            ("Open project", self.choose_project),
            ("New pipeline", self.new_pipeline),
            ("Connections", lambda: self.set_connection()),
            ("Validate", self.validate),
            ("Run", self.run),
            ("Cancel", self.cancel),
        ):
            if name in ("New pipeline", "Validate"):
                bar.addSeparator()
            self.actions_by_name[name] = bar.addAction(name, slot)

    def _add_parts(self) -> None:
        left = QWidget()
        column = QVBoxLayout(left)
        column.setContentsMargins(6, 6, 0, 6)
        self.project_label = QLabel()
        self.project_label.setWordWrap(True)
        self.pipelines = QListWidget()
        self.pipelines.currentItemChanged.connect(self._open_pipeline)
        column.addWidget(self.project_label)
        column.addWidget(self.pipelines)
        self.canvas = Canvas()
        self.files = QListWidget()
        self.files.currentItemChanged.connect(self._show_file)
        self.text = QPlainTextEdit(readOnly=True)
        fixed = QFontDatabase.systemFont(QFontDatabase.SystemFont.FixedFont)
        self.text.setFont(fixed)
        self.text.setLineWrapMode(QPlainTextEdit.LineWrapMode.NoWrap)
        files = QSplitter()
        files.addWidget(self.files)
        files.addWidget(self.text)
        files.setSizes([240, 760])
        self.tasks = QTableWidget(0, len(_COLUMNS))
        self.tasks.setHorizontalHeaderLabels(list(_COLUMNS))
        self.tasks.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self.tasks.verticalHeader().hide()
        self.tasks.verticalHeader().setDefaultSectionSize(24)
        self.tasks.horizontalHeader().setStretchLastSection(True)
        for position, width in enumerate((180, 360, 80, 70)):
            self.tasks.setColumnWidth(position, width)
        self.log = QPlainTextEdit(readOnly=True)
        self.log.setFont(fixed)
        self.tabs = QTabWidget()
        for widget, title in (
            (self.canvas, "Flow"),
            (self.files, "Files"),
            (self.tasks, "Steps"),
            (self.log, "Log"),
        ):
            self.tabs.addTab(files if widget is self.files else widget, title)
        split = QSplitter()
        split.addWidget(left)
        split.addWidget(self.tabs)
        split.setStretchFactor(1, 1)
        split.setSizes([240, 960])
        self.setCentralWidget(split)

    def _enable(self) -> None:
        """Let the user do only what can be done now."""
        busy = self.job is not None
        has = {
            "New project": not busy,
            "Open project": not busy,
            "New pipeline": self.project is not None and not busy,
            "Connections": not busy,
            "Validate": self.pipeline is not None and not busy,
            "Run": bool(self.plans) and not busy,
            "Cancel": busy,
        }
        for name, enabled in has.items():
            self.actions_by_name[name].setEnabled(enabled)
        self.pipelines.setEnabled(not busy)

    def say(self, text: str) -> None:
        """A word about what happens, in the status bar."""
        self.statusBar().showMessage(text)

    def inform(self, title: str, text: str) -> None:
        """Something to read before going on."""
        QMessageBox.information(self, title, text)

    def warn(self, title: str, text: str) -> None:
        QMessageBox.warning(self, title, text)

    # -- the project ------------------------------------------------------
    def new_project(self) -> None:
        dialog = NewProjectDialog(self)
        if dialog.exec():
            self.open_project(dialog.project)

    def choose_project(self) -> None:
        folder = QFileDialog.getExistingDirectory(self, "Open a project")
        if folder:
            self.open_project(Path(folder))

    def open_project(self, folder: Path) -> None:
        folder = folder.expanduser().resolve()
        if not any((folder / name).is_file() for name in ENVIRONMENT_FILE_NAMES):
            self.warn(
                "Not a project",
                f"{folder} has no {ENVIRONMENT_FILE_NAMES[0]}. Create a project, or "
                "open the folder of one.",
            )
            return
        self.project = folder
        self.project_label.setText(folder.name)
        self.project_label.setToolTip(str(folder))
        self._list_pipelines()

    def _list_pipelines(self, chosen: Path | None = None) -> None:
        project = self._opened()
        self.pipelines.blockSignals(True)
        self.pipelines.clear()
        for path, kind in project_pipelines(project).items():
            title = self._titles.get(kind, kind)
            item = QListWidgetItem(f"{_name(path, project)}\n{title}")
            item.setData(_FILE, path)
            self.pipelines.addItem(item)
            if path == chosen:
                self.pipelines.setCurrentItem(item)
        if self.pipelines.currentItem() is None:
            self.pipelines.setCurrentRow(0)
        self.pipelines.blockSignals(False)
        self._open_pipeline()

    @property
    def pipeline(self) -> Path | None:
        item = self.pipelines.currentItem()
        return item.data(_FILE) if item else None

    def _opened(self) -> Path:
        """The project that is open, which the actions on its pipelines need."""
        if self.project is None:
            raise ValueError("No project is open")
        return self.project

    def new_pipeline(self) -> None:
        project = self._opened()
        pipelines = {
            _name(path, project): found
            for path, found in project_pipelines(project).items()
        }
        choices = Choices(pipelines, self.connections.names, self.set_connection)
        dialog = NewPipelineDialog(project, choices, self.connections, self)
        if dialog.exec():
            self._list_pipelines(dialog.created)
            if dialog.notes:
                self.inform("The pipeline was created", "\n\n".join(dialog.notes))

    def set_connection(self, name: str = "") -> None:
        ConnectionDialog(self.connections, name, self).exec()

    # -- the pipeline -----------------------------------------------------
    def _show_none(self) -> None:
        self.plans, self._flow, self.states = [], None, {}
        self.files.clear()
        self.text.clear()
        self.tasks.setRowCount(0)
        text = "Create a pipeline with “New pipeline”."
        if self.project is None:
            text = "Create a project, or open one."
        self.canvas.show_text(text)
        self._enable()

    def _open_pipeline(self, *_) -> None:
        self._show_none()
        if self.pipeline is None:
            return
        folder = self.pipeline.parent
        for path in sorted(path for path in folder.rglob("*") if path.is_file()):
            item = QListWidgetItem(path.relative_to(folder).as_posix(), self.files)
            item.setData(_FILE, path)
            if path == self.pipeline:
                self.files.setCurrentItem(item)
        self.canvas.show_text("Reading the pipeline...")
        self._start(jobs.ReadPipeline(self.pipeline), self._read, "Reading...")

    def _show_file(self, item: QListWidgetItem | None, *_) -> None:
        if item is not None:
            path = item.data(_FILE)
            self.text.setPlainText(path.read_text(encoding="utf-8", errors="replace"))

    def _start(self, operation: jobs.Operation, done, text: str) -> None:
        job = Job(operation, self.project, self.connections.variables, self)
        job.logged.connect(self.log.appendPlainText)
        job.task.connect(self._task)
        for signal, slot in (
            (job.done, done),
            (job.failed, self._failed),
            (job.cancelled, self._cancelled),
        ):
            signal.connect(self._ended)
            signal.connect(slot)
        self.job = job
        self.say(text)
        self._enable()
        job.start()

    def _ended(self, *_) -> None:
        self.job = None
        self._enable()

    def _failed(self, failure: jobs.Failure) -> None:
        self.say("Failed")
        self.log.appendPlainText(failure.message)
        if not self.plans:
            self.canvas.show_text("This pipeline cannot be read. The log says why.")
        self.warn("It failed", failure.message)

    def _cancelled(self) -> None:
        self.say("Cancelled")
        for task, state in self.states.items():
            if state == "running":
                self.states[task] = "not_run"
        self._draw()

    def cancel(self) -> None:
        if self.job is not None:
            self.say("Cancelling...")
            self.job.cancel()

    def _read(self, plans: list[dict]) -> None:
        self.plans = plans
        lanes, arrows = [], []
        for plan in plans:
            drawn = flow(plan)
            lanes += drawn.lanes
            arrows += drawn.arrows
        self._flow = Flow(lanes, arrows)
        self._list_tasks()
        self._draw()
        self.say("")
        self._enable()

    def _draw(self) -> None:
        if self._flow is not None:
            self.canvas.draw(self._flow, self.states)

    def _list_tasks(self) -> None:
        self._rows = {}
        if self._flow is None:
            return
        boxes = [(lane, box) for lane in self._flow.lanes for box in lane.boxes]
        self.tasks.setRowCount(sum(len(box.tasks) for _, box in boxes))
        for lane, box in boxes:
            for task in box.tasks:
                row = self._rows[task] = len(self._rows)
                step = f"{box.title}: {task.rpartition('.')[2]}"
                for column, text in enumerate((lane.title, step, "", "", "")):
                    self.tasks.setItem(row, column, QTableWidgetItem(text))

    def _task(self, told: tuple) -> None:
        task, state, seconds, error = told
        self.states[task] = state
        row = self._rows[task]
        shown = (STATES[state][1], "" if seconds is None else f"{seconds:.1f}", error)
        for column, text in enumerate(shown, start=2):
            self.tasks.setItem(row, column, QTableWidgetItem(text or ""))
        self._draw()

    def validate(self) -> None:
        if self.pipeline is None:
            return
        self._start(jobs.ReadPipeline(self.pipeline), self._validated, "Validating...")

    def _validated(self, plans: list[dict]) -> None:
        self._read(plans)
        problems = [
            problem["message"] for plan in plans for problem in plan["problems"]
        ]
        if problems:
            self.warn("The pipeline cannot run here", "\n\n".join(problems))
        else:
            count = sum(len(plan["tasks"]) for plan in plans)
            self.say(f"Valid: its {count} tasks can run on this machine")

    def run(self) -> None:
        start = next((plan["start_date"] for plan in self.plans), None)
        first = start or dt.datetime.now(dt.UTC) - dt.timedelta(days=1)
        dialog = RunDialog(dt.date(first.year, first.month, first.day), self)
        if dialog.exec():
            self.run_day(dialog.date, dialog.local)

    def run_day(self, date: dt.date, local: bool = False) -> None:
        """Run the pipeline over the data of ``date``."""
        start = dt.datetime.combine(date, dt.time(), dt.UTC)
        request = RunRequest(
            str(self.pipeline),
            logical_date=start,
            data_interval_start=start,
            data_interval_end=start + dt.timedelta(days=1),
            local=local,
        )
        self.states = {}
        self._list_tasks()
        self._draw()
        self._start(jobs.RunPipeline(request), self._ran, "Running...")

    def _ran(self, outcomes: dict[str, str | None]) -> None:
        reasons = [reason for reason in outcomes.values() if reason]
        if reasons:
            self.say("The run failed")
            self.warn("The run failed", "\n\n".join(reasons))
        else:
            self.say("The run succeeded")

    def closeEvent(self, event) -> None:
        """Stop the run that the window started."""
        if self.job is not None:
            self.job.cancel()
        super().closeEvent(event)
