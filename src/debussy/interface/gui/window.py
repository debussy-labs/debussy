"""The window of the app: a project, its pipelines, and the one that is open."""

import datetime as dt
from dataclasses import replace
from pathlib import Path

from PySide6.QtCore import QModelIndex, QSize
from PySide6.QtGui import QAction, QActionGroup
from PySide6.QtWidgets import (
    QFileDialog,
    QLabel,
    QMainWindow,
    QMenu,
    QMessageBox,
    QSizePolicy,
    QSplitter,
    QStackedWidget,
    QToolButton,
    QVBoxLayout,
    QWidget,
)

from debussy.application.environment import find_environment_file, uses_cloud
from debussy.application.history import SavedRun, saved_runs
from debussy.application.runs import RunRequest
from debussy.application.sample import create_sample_database
from debussy.core.local import DEFAULT_LOCAL_HOME, ENVIRONMENT_FILE_NAMES
from debussy.interface.gui import jobs, theme
from debussy.interface.gui.connections import Connections
from debussy.interface.gui.dialogs import (
    ConnectionDialog,
    NewPipelineDialog,
    NewProjectDialog,
    RunDialog,
)
from debussy.interface.gui.forms import forms
from debussy.interface.gui.pages.browser import BrowserPage
from debussy.interface.gui.pages.environment import EnvironmentPage
from debussy.interface.gui.pages.files.page import FilePage
from debussy.interface.gui.pages.files.panel import TextPanel
from debussy.interface.gui.pages.files.texts import Texts
from debussy.interface.gui.pages.home import SAMPLE, HomePage, Progress, icon
from debussy.interface.gui.pages.pipeline import PipelinePage
from debussy.interface.gui.process import Job
from debussy.interface.gui.project import (
    environment_file,
    pipeline_files,
    pipeline_name,
    project_pipelines,
)
from debussy.interface.gui.sidebar import Kind, Place, Sidebar
from debussy.interface.gui.theme import Theme
from debussy.interface.gui.widgets import Choices

#: The connection to the sample database, and its file in the project: with the other
#: data of local runs, which git ignores.
_SAMPLE = "sample"
_SAMPLE_FILE = Path(DEFAULT_LOCAL_HOME) / "data/sources/sample.db"


def _sample_settings(project: Path) -> dict[str, str]:
    return {"type": "sqlite", "path": str(project / _SAMPLE_FILE)}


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
        self._add_actions()
        self._add_parts()
        self._show_none()

    def _add_actions(self) -> None:
        bar = self.bar = self.addToolBar("Actions")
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
            ("Data", self.explore, "See the tables of a source or of the warehouse"),
        ):
            if name in ("New project", "New pipeline"):
                bar.addSeparator()
            action = bar.addAction(name, slot)
            action.setToolTip(tip)
            self.actions_by_name[name] = action
        space = QWidget()
        space.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Preferred)
        bar.addWidget(space)
        bar.addWidget(self._theme_button())
        # The bar is about the project. These are in a page.
        for name, slot, tip in (
            (SAMPLE, self.use_sample, "Create a shop to try Debussy with"),
            (
                "Validate",
                self.validate,
                "Check that the pipeline can run on this machine, without running it",
            ),
            ("Run", self.run, "Run the pipeline on this machine, for a day of data"),
            ("Cancel", self.cancel, "Stop what is running"),
        ):
            action = QAction(name, self)
            action.triggered.connect(lambda _=False, slot=slot: slot())
            action.setToolTip(tip)
            self.actions_by_name[name] = action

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
        self._titles = {form.type: form.title for form in forms()}
        self.sidebar = Sidebar(self._titles)
        self.sidebar.opened.connect(self._open)
        column.addWidget(self.project_label)
        column.addWidget(self.sidebar)
        self.home = HomePage()
        self.home.asked.connect(lambda name: self.actions_by_name[name].trigger())
        self.texts = Texts()
        self.environment = EnvironmentPage(self._text_panel())
        self.environment.saved.connect(self._environment_saved)
        self.file = FilePage(self._text_panel())
        self.file.text.saved.connect(self._text_saved)
        self.work = PipelinePage(
            [self.actions_by_name[name] for name in ("Validate", "Run", "Cancel")],
            self._text_panel(),
        )
        self.work.text.saved.connect(self._text_saved)
        self.work.model.saved.connect(self._model_saved)
        self.work.runs.again.connect(self.run_again)
        self.work.runs.resumed.connect(self.resume)
        self.pages = QStackedWidget()
        self.data = BrowserPage()
        self.data.asked.connect(self._explore)
        self.data.wanted.connect(self._read_columns)
        self.data.stopped.connect(self.cancel)
        for page in (self.home, self.environment, self.file, self.work, self.data):
            self.pages.addWidget(page)
        split = QSplitter()
        split.addWidget(left)
        split.addWidget(self.pages)
        split.setStretchFactor(1, 1)
        split.setSizes([260, 940])
        self.setCentralWidget(split)

    def _text_panel(self) -> TextPanel:
        """An editor of files, which share their changes."""
        return TextPanel(self.texts, self.connections.names)

    def _enable(self) -> None:
        """Let the user do only what can be done now."""
        busy = self.job is not None
        has = {
            "Home": not busy,
            "New project": not busy,
            "Open project": not busy,
            "New pipeline": self.project is not None and not busy,
            "Connections": not busy,
            "Data": self.project is not None and not busy,
            SAMPLE: self.project is not None and not busy,
            "Validate": self.pipeline is not None and not busy,
            "Run": bool(self.plans) and not busy,
            "Cancel": busy,
        }
        for name, enabled in has.items():
            self.actions_by_name[name].setEnabled(enabled)
        self.home.enable(has)
        self.data.set_busy(busy)
        self.work.runs.set_busy(busy or not self.plans)
        self.sidebar.setEnabled(not busy)
        for page in (self.work, self.file, self.environment):
            page.text.set_busy(busy)

    def say(self, text: str) -> None:
        """A word about what happens, in the status bar."""
        self.statusBar().showMessage(text)

    def inform(self, title: str, text: str) -> None:
        """Something to read before going on."""
        QMessageBox.information(self, title, text)

    def confirm(self, title: str, text: str) -> bool:
        found = QMessageBox.question(self, title, text)
        return found is QMessageBox.StandardButton.Yes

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
        self._change_sample(folder)
        self.project = folder
        self.data.reset()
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
        runs = saved_runs(self.project) if self.project else []
        self.home.show_progress(
            Progress(
                self.project.name if self.project else "",
                tuple(self.connections.names()),
                len(pipelines),
                next((run.result.dag_id for run in runs if run.result.succeeded), ""),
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
            self.pages.setCurrentWidget(self.work)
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
        elif self.pages.currentWidget() is self.data:
            self.data.show_databases(self.connections.names())

    def _change_sample(self, folder: Path) -> None:
        """Set the connection to the sample database of ``folder``, when it has one.

        It has no password, so nothing is asked again. The user may have another
        connection with this name, which stays.
        """
        if self.project is not None:
            last = _sample_settings(self.project)
            if self.connections.settings(_SAMPLE) == last:
                self.connections.forget(_SAMPLE)
        if (folder / _SAMPLE_FILE).exists() and _SAMPLE not in self.connections.names():
            self.connections.set(_SAMPLE, _sample_settings(folder))

    def use_sample(self) -> None:
        """Create a database to try Debussy with, and set the connection to it."""
        path = self._opened() / _SAMPLE_FILE
        if not path.exists():
            create_sample_database(path)
        self.connections.set(_SAMPLE, _sample_settings(self._opened()))
        self.show_home()
        self.inform(
            "The sample database is ready",
            "It has the customers, products and orders of a shop, and the connection "
            "“sample” goes to it.\n\nNow create a pipeline “From a database”, with "
            f"“sample” as its source.\n\n{path}",
        )

    # -- the data ---------------------------------------------------------
    def explore(self) -> None:
        """Show the databases of the project."""
        self.pages.setCurrentWidget(self.data)
        self.sidebar.setCurrentIndex(QModelIndex())
        self.data.show_databases(self.connections.names())

    def _explore(
        self, operation: jobs.ListTables | jobs.ReadRows | jobs.DrawSource
    ) -> None:
        job = self._job(operation)
        for signal in (job.done, job.failed, job.cancelled):
            signal.connect(lambda *_: self.say(""))
        match operation:
            case jobs.ListTables():
                job.done.connect(self.data.show_tables)
            case jobs.ReadRows():
                job.done.connect(self.data.show_rows)
            case jobs.DrawSource():
                job.done.connect(self.data.show_diagram)
        job.failed.connect(lambda failure: self.data.show_problem(failure.message))
        job.cancelled.connect(lambda: self.data.show_problem("It was cancelled"))
        self._launch(job, "Reading the data...")

    def _read_columns(self, operation: jobs.ReadColumns) -> None:
        """Read the columns to propose, without stopping the rest of the window."""
        job = Job(operation, self.project, self.connections.variables, self)
        job.done.connect(lambda found: self.data.show_columns(operation, found))
        job.start()

    # -- the pipeline -----------------------------------------------------
    def _show_none(self) -> None:
        self.pipeline = None
        self.plans = []
        self.work.clear()
        self._enable()

    def _open_pipeline(self, path: Path) -> None:
        self._show_none()
        self.pipeline = path
        project = self._opened()
        pipelines = project_pipelines(project)
        kind = pipelines.get(path, "")
        self.work.show_name(
            pipeline_name(path, project),
            f"{self._titles.get(kind, kind)} · {path.relative_to(project).as_posix()}",
            pipeline_files(path, pipelines),
        )
        self._start(jobs.ReadPipeline(path), self._read, "Reading...")

    def _job(self, operation: jobs.Operation) -> Job:
        """The only job until it ends, which the window knows before its other slots."""
        job = Job(operation, self.project, self.connections.variables, self)
        for signal in (job.done, job.failed, job.cancelled):
            signal.connect(self._ended)
        return job

    def _launch(self, job: Job, text: str) -> None:
        self.job = job
        self.say(text)
        self._enable()
        job.start()

    def _start(self, operation: jobs.Operation, done, text: str) -> None:
        """Do something with the pipeline that is open."""
        job = self._job(operation)
        self.work.forget_problem()
        job.logged.connect(self.work.add_log)
        job.task.connect(self.work.show_task)
        for signal, slot in (
            (job.done, done),
            (job.failed, self._failed),
            (job.cancelled, self._cancelled),
        ):
            signal.connect(slot)
            signal.connect(lambda *_: self.work.runs.ended())
        self._launch(job, text)

    def _ended(self, *_) -> None:
        self.job = None
        self._enable()

    def _failed(self, failure: jobs.Failure) -> None:
        self.say("Failed")
        self.work.show_problem(failure.message)
        self.warn("It failed", failure.message)

    def _cancelled(self) -> None:
        self.say("Cancelled")
        self.work.show_cancelled()

    def cancel(self) -> None:
        if self.job is not None:
            self.say("Cancelling...")
            self.job.cancel()

    def _read(self, reading: jobs.Reading) -> None:
        self.plans = reading.plans
        self.work.show_plans(reading.plans)
        self.work.runs.show_runs(
            self.project, [plan["dag_id"] for plan in reading.plans]
        )
        self.work.show_model(reading.model)
        self.say("")
        self._enable()

    def _model_saved(self) -> None:
        """Draw the steps of the new tables."""
        if self.pipeline is not None:
            self.work.text.show_file(self.work.text.path)  # the file has the new model
            self._start(jobs.ReadPipeline(self.pipeline), self._read, "Reading...")

    def _text_saved(self, path: Path) -> None:
        """Read the pipeline again, when the file is of it."""
        self.say(f"{path.name} was saved")
        if self.pipeline is not None and self.pipeline.parent in path.parents:
            self._start(jobs.ReadPipeline(self.pipeline), self._read, "Reading...")

    def _has_unsaved(self) -> bool:
        """Whether the pipeline has changes that a run would not see."""
        folder = self.pipeline and self.pipeline.parent
        texts = [path.name for path in self.texts.changed() if folder in path.parents]
        if texts:
            self.warn(
                "The text is not saved",
                f"{', '.join(texts)} has changes that are not in the file. Save them in "
                "YAML, or undo them, and try again.",
            )
            return True
        if self.pipeline not in self.work.model.unsaved():
            return False
        self.warn(
            "The model is not saved",
            "The pipeline still has the model of its file. Save the changes of the "
            "model, or undo them, and try again.",
        )
        return True

    def validate(self) -> None:
        if self.pipeline is None or self._has_unsaved():
            return
        self._start(jobs.ReadPipeline(self.pipeline), self._validated, "Validating...")

    def _validated(self, reading: jobs.Reading) -> None:
        self._read(reading)
        problems = [
            problem["message"] for plan in reading.plans for problem in plan["problems"]
        ]
        if problems:
            self.warn("The pipeline cannot run here", "\n\n".join(problems))
        else:
            count = sum(len(plan["tasks"]) for plan in reading.plans)
            self.say(f"Valid: its {count} tasks can run on this machine")

    def run(self) -> None:
        if self._has_unsaved():
            return
        start = next((plan["start_date"] for plan in self.plans), None)
        first = start or dt.datetime.now(dt.UTC) - dt.timedelta(days=1)
        environment = self.pipeline and find_environment_file(self.pipeline)
        dialog = RunDialog(
            dt.date(first.year, first.month, first.day),
            in_cloud=environment is None or uses_cloud(environment),
            parent=self,
        )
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
        self._run(request)

    def run_again(self, run: SavedRun) -> None:
        """Run the pipeline over the data of an earlier run."""
        context = run.result.context
        self._run_as(
            run,
            RunRequest(
                str(self.pipeline),
                logical_date=context.logical_date,
                data_interval_start=context.data_interval_start,
                data_interval_end=context.data_interval_end,
                params=dict(context.params),
            ),
        )

    def resume(self, run: SavedRun) -> None:
        """Do what a run did not get to do, in the same run."""
        self._run_as(run, RunRequest(str(self.pipeline), resume=str(run.summary)))

    def _run_as(self, run: SavedRun, request: RunRequest) -> None:
        """Run where ``run`` did: in the cloud, or without it."""
        if self._has_unsaved():
            return
        local = run.result.local
        environment = self.pipeline and find_environment_file(self.pipeline)
        if local is None and (environment is None or uses_cloud(environment)):
            self.warn(
                "Where did it run?",
                "This run is from an earlier version, and does not say if it used the "
                "cloud. Use “Run”, which asks.",
            )
            return
        self._run(replace(request, local=bool(local)))

    def _run(self, request: RunRequest) -> None:
        self.work.start_again()
        self.pages.setCurrentWidget(self.work)
        self._start(jobs.RunPipeline(request), self._ran, "Running...")

    def _ran(self, outcomes: dict[str, str | None]) -> None:
        reasons = [reason for reason in outcomes.values() if reason]
        if reasons:
            self.say("The run failed")
            self.warn("The run failed", "\n\n".join(reasons))
        else:
            self.say("The run succeeded")

    def closeEvent(self, event) -> None:
        """Stop the run that the window started, unless something is not saved."""
        paths = dict.fromkeys([*self.work.model.unsaved(), *self.texts.changed()])
        unsaved = [f"{path.parent.name}/{path.name}" for path in paths]
        if unsaved and not self.confirm(
            "Close without saving?",
            f"{', '.join(unsaved)} has changes that are not saved.",
        ):
            event.ignore()
            return
        if self.job is not None:
            self.job.cancel()
        super().closeEvent(event)
