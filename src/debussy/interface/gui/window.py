"""The window of the app: a project, its pipelines, and the one that is open."""

import datetime as dt
from pathlib import Path

from PySide6.QtCore import QModelIndex, QSize
from PySide6.QtGui import QAction, QActionGroup, QFontDatabase
from PySide6.QtWidgets import (
    QFileDialog,
    QLabel,
    QMainWindow,
    QMenu,
    QMessageBox,
    QPlainTextEdit,
    QSizePolicy,
    QSplitter,
    QStackedWidget,
    QTableWidget,
    QTableWidgetItem,
    QTabWidget,
    QToolButton,
    QVBoxLayout,
    QWidget,
)

from debussy.application.runs import RunRequest
from debussy.application.sample import create_sample_database
from debussy.core.local import DEFAULT_LOCAL_HOME, ENVIRONMENT_FILE_NAMES
from debussy.interface.gui import jobs, theme
from debussy.interface.gui.canvas import SAYS, Canvas
from debussy.interface.gui.connections import Connections
from debussy.interface.gui.dialogs import (
    ConnectionDialog,
    NewPipelineDialog,
    NewProjectDialog,
    RunDialog,
)
from debussy.interface.gui.flow import Flow, flow
from debussy.interface.gui.forms import forms
from debussy.interface.gui.pages import (
    SAMPLE,
    EnvironmentPage,
    FilePage,
    HomePage,
    Progress,
    icon,
)
from debussy.interface.gui.process import Job
from debussy.interface.gui.project import (
    environment_file,
    pipeline_name,
    project_pipelines,
)
from debussy.interface.gui.sidebar import Kind, Place, Sidebar
from debussy.interface.gui.theme import Theme
from debussy.interface.gui.widgets import Choices

_COLUMNS = ("Movement", "Step", "State", "Seconds", "Error")


class Window(QMainWindow):
    def __init__(self) -> None:
        super().__init__()
        self.setWindowTitle("Debussy (experimental)")
        self.setWindowIcon(icon())
        self.resize(1200, 720)
        self.project: Path | None = None
        #: The file of the pipeline that is open.
        self.pipeline: Path | None = None
        self.connections = Connections()
        self.job: Job | None = None
        #: The plans of the pipeline that shows, as data.
        self.plans: list[dict] = []
        self._flow: Flow | None = None
        #: Task -> its row in the steps.
        self._rows: dict[str, int] = {}
        self.states: dict[str, str] = {}
        self._add_actions()
        self._add_parts()
        self._show_none()

    def _add_actions(self) -> None:
        bar = self.addToolBar("Actions")
        bar.setMovable(False)
        bar.setIconSize(QSize(0, 0))
        self.actions_by_name = {}
        for name, slot, tip in (
            ("Home", self.show_home, "How to start, step by step"),
            ("New project", self.new_project, "Create the folder of a project"),
            ("Open project", self.choose_project, "Open the folder of a project"),
            (
                "New pipeline",
                self.new_pipeline,
                "Bring data in, transform it or send it out. Needs a project",
            ),
            (
                "Connections",
                lambda: self.set_connection(),
                "Say how to reach a database. It is kept until you close the app",
            ),
            (
                "Validate",
                self.validate,
                "Check that the pipeline can run on this machine, without running it",
            ),
            ("Run", self.run, "Run the pipeline on this machine, for a day of data"),
            ("Cancel", self.cancel, "Stop what is running"),
        ):
            if name in ("New project", "New pipeline", "Validate"):
                bar.addSeparator()
            action = bar.addAction(name, slot)
            action.setToolTip(tip)
            self.actions_by_name[name] = action
        space = QWidget()
        space.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Preferred)
        bar.addWidget(space)
        bar.addWidget(self._theme_button())
        # Only the first page has it.
        sample = QAction(SAMPLE, self)
        sample.triggered.connect(self.use_sample)
        self.actions_by_name[SAMPLE] = sample

    def _theme_button(self) -> QToolButton:
        self.themes = QActionGroup(self)  # only one is checked
        menu = QMenu(self)
        for item in Theme:
            action = menu.addAction(str(item))
            action.setCheckable(True)
            action.setChecked(item is theme.saved())
            action.triggered.connect(lambda _=False, item=item: theme.choose(item))
            self.themes.addAction(action)
        button = QToolButton()
        button.setText("Theme")
        button.setToolTip("Show the app with light or dark colors")
        button.setMenu(menu)
        button.setPopupMode(QToolButton.ToolButtonPopupMode.InstantPopup)
        return button

    def _add_parts(self) -> None:
        left = QWidget()
        column = QVBoxLayout(left)
        column.setContentsMargins(6, 6, 0, 6)
        self.project_label = QLabel()
        self.project_label.setWordWrap(True)
        self.sidebar = Sidebar({form.type: form.title for form in forms()})
        self.sidebar.opened.connect(self._open)
        column.addWidget(self.project_label)
        column.addWidget(self.sidebar)
        self.canvas = Canvas()
        self.tasks = QTableWidget(0, len(_COLUMNS))
        self.tasks.setHorizontalHeaderLabels(list(_COLUMNS))
        self.tasks.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self.tasks.verticalHeader().hide()
        self.tasks.verticalHeader().setDefaultSectionSize(24)
        self.tasks.horizontalHeader().setStretchLastSection(True)
        for position, width in enumerate((180, 360, 80, 70)):
            self.tasks.setColumnWidth(position, width)
        self.log = QPlainTextEdit(readOnly=True)
        self.log.setFont(QFontDatabase.systemFont(QFontDatabase.SystemFont.FixedFont))
        self.tabs = QTabWidget()
        for widget, title in (
            (self.canvas, "Flow"),
            (self.tasks, "Steps"),
            (self.log, "Log"),
        ):
            self.tabs.addTab(widget, title)
        self.home = HomePage()
        self.home.asked.connect(lambda name: self.actions_by_name[name].trigger())
        self.environment = EnvironmentPage()
        self.environment.saved.connect(self._environment_saved)
        self.file = FilePage()
        self.pages = QStackedWidget()
        for page in (self.home, self.environment, self.file, self.tabs):
            self.pages.addWidget(page)
        split = QSplitter()
        split.addWidget(left)
        split.addWidget(self.pages)
        split.setStretchFactor(1, 1)
        split.setSizes([260, 940])
        self.setCentralWidget(split)

    def _enable(self) -> None:
        """Let the user do only what can be done now."""
        busy = self.job is not None
        has = {
            "Home": not busy,
            "New project": not busy,
            "Open project": not busy,
            "New pipeline": self.project is not None and not busy,
            "Connections": not busy,
            SAMPLE: self.project is not None and not busy,
            "Validate": self.pipeline is not None and not busy,
            "Run": bool(self.plans) and not busy,
            "Cancel": busy,
        }
        for name, enabled in has.items():
            self.actions_by_name[name].setEnabled(enabled)
        self.home.enable(has)
        self.sidebar.setEnabled(not busy)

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
        if environment_file(folder) is None:
            self.warn(
                "Not a project",
                f"{folder} has no {ENVIRONMENT_FILE_NAMES[0]}. Create a project, or "
                "open the folder of one.",
            )
            return
        self.project = folder
        self.project_label.setText(folder.name)
        self.project_label.setToolTip(str(folder))
        self._list_files()

    def _list_files(self, chosen: Path | None = None) -> None:
        """Show the files of the project, and open the pipeline ``chosen``."""
        project = self._opened()
        self.sidebar.show_project(project)
        self._show_none()
        pipelines = list(project_pipelines(project))
        if pipelines:
            path = chosen if chosen in pipelines else pipelines[0]
            self.sidebar.choose(Place(Kind.PIPELINE, path, path))
        else:
            self.show_home()

    def show_home(self) -> None:
        """How to start, and what is done of it."""
        pipelines = project_pipelines(self.project) if self.project else {}
        self.home.show_progress(
            Progress(
                self.project.name if self.project else "",
                tuple(self.connections.names()),
                len(pipelines),
            )
        )
        self.pages.setCurrentWidget(self.home)
        self.sidebar.setCurrentIndex(QModelIndex())

    def _open(self, place: Place) -> None:
        """Show what the user chose in the side bar."""
        if place.kind is Kind.ENVIRONMENT:
            self.environment.show_environment(place.path)
            self.pages.setCurrentWidget(self.environment)
        elif place.kind is Kind.FILE:
            self.file.show_file(
                place.path, place.path.relative_to(self._opened()).as_posix()
            )
            self.pages.setCurrentWidget(self.file)
        else:
            self.pages.setCurrentWidget(self.tabs)
            # The one that is open keeps the states of its last run.
            if place.path != self.pipeline:
                self._open_pipeline(place.path)

    def _environment_saved(self) -> None:
        self._show_none()  # the pipeline reads the new values when it opens again
        self.say("The environment was saved")

    def _opened(self) -> Path:
        """The project that is open, which the actions on its pipelines need."""
        if self.project is None:
            raise ValueError("No project is open")
        return self.project

    def new_pipeline(self) -> None:
        project = self._opened()
        pipelines = {
            pipeline_name(path, project): found
            for path, found in project_pipelines(project).items()
        }
        choices = Choices(pipelines, self.connections.names, self.set_connection)
        dialog = NewPipelineDialog(project, choices, self.connections, self)
        if dialog.exec():
            self._list_files(dialog.created)
            if dialog.notes:
                self.inform("The pipeline was created", "\n\n".join(dialog.notes))

    def set_connection(self, name: str = "") -> None:
        ConnectionDialog(self.connections, name, self).exec()
        if self.pages.currentWidget() is self.home:
            self.show_home()

    def use_sample(self) -> None:
        """Create a database to try Debussy with, and set the connection to it."""
        # With the other data of local runs, which git ignores.
        path = self._opened() / DEFAULT_LOCAL_HOME / "data/sources/sample.db"
        if not path.exists():
            create_sample_database(path)
        self.connections.set("sample", {"type": "sqlite", "path": str(path)})
        self.show_home()
        self.inform(
            "The sample database is ready",
            "It has the customers, products and orders of a shop, and the connection "
            "“sample” goes to it.\n\nNow create a pipeline “From a database”, with "
            f"“sample” as its source.\n\n{path}",
        )

    # -- the pipeline -----------------------------------------------------
    def _show_none(self) -> None:
        self.pipeline = None
        self.plans, self._flow, self.states = [], None, {}
        self.tasks.setRowCount(0)
        self._enable()

    def _open_pipeline(self, path: Path) -> None:
        self._show_none()
        self.pipeline = path
        self.canvas.show_text("Reading the pipeline...")
        self._start(jobs.ReadPipeline(path), self._read, "Reading...")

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
        shown = (SAYS[state], "" if seconds is None else f"{seconds:.1f}", error)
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
        self.pages.setCurrentWidget(self.tabs)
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
