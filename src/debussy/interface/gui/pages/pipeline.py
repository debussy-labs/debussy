"""The pipeline that is open: what the user can do with it, its drawing and its runs."""

from collections.abc import Sequence
from pathlib import Path

from PySide6.QtGui import QAction, QFontDatabase
from PySide6.QtWidgets import (
    QHBoxLayout,
    QPlainTextEdit,
    QTabWidget,
    QToolButton,
    QVBoxLayout,
    QWidget,
)

from debussy.application.modeling.draft import Draft
from debussy.interface.gui.drawing.flow import Flow, flow
from debussy.interface.gui.drawing.steps import Steps
from debussy.interface.gui.pages.files.panel import TextPanel
from debussy.interface.gui.pages.modeler import ModelPage
from debussy.interface.gui.pages.runs.page import RunsPage
from debussy.interface.gui.widgets import small_text, title_label


class PipelinePage(QWidget):
    """A pipeline, with the ``actions`` on it next to its name."""

    def __init__(self, actions: Sequence[QAction], text: TextPanel) -> None:
        super().__init__()
        self._flow: Flow | None = None
        self.states: dict[str, str] = {}
        self.name = title_label("", 4)
        self.about = small_text()
        header = QHBoxLayout()
        header.setContentsMargins(6, 6, 6, 0)
        words = QVBoxLayout()
        words.addWidget(self.name)
        words.addWidget(self.about)
        header.addLayout(words, stretch=1)
        for action in actions:
            button = QToolButton()
            button.setDefaultAction(action)
            header.addWidget(button)
        self.canvas = Steps()
        self.runs = RunsPage()
        #: Why the pipeline cannot be read or run, with the log of it.
        self.problem = QPlainTextEdit(readOnly=True)
        self.problem.setFont(
            QFontDatabase.systemFont(QFontDatabase.SystemFont.FixedFont)
        )
        self.model = ModelPage()
        self.text = text
        self.tabs = QTabWidget()
        for widget, title in (
            (self.canvas, "Flow"),
            (self.model, "Model"),
            (self.text, "YAML"),
            (self.runs, "Runs"),
            (self.problem, "Problem"),
        ):
            self.tabs.addTab(widget, title)
        self.show_model(None)
        self.forget_problem()
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addLayout(header)
        layout.addWidget(self.tabs, stretch=1)

    def show_name(self, name: str, about: str, files: Sequence[Path]) -> None:
        """Start to show a pipeline, which is the first of its ``files``."""
        self.name.setText(name)
        self.about.setText(about)
        self.canvas.show_text("Reading the pipeline...")
        self.text.show_files(files, files[0].parent)

    def clear(self) -> None:
        self._flow, self.states = None, {}
        self.show_model(None)
        self.runs.show_runs(None, ())
        self.forget_problem()

    def show_plans(self, plans: Sequence[dict]) -> None:
        """Draw the pipeline from its plans, as data."""
        lanes, arrows = [], []
        for plan in plans:
            drawn = flow(plan)
            lanes += drawn.lanes
            arrows += drawn.arrows
        self._flow = Flow(lanes, arrows)
        self._draw()

    def show_model(self, model: Draft | None) -> None:
        """Draw the tables that the pipeline writes, when it declares a model."""
        self.tabs.setTabVisible(self.tabs.indexOf(self.model), model is not None)
        if model is not None:
            self.model.show_draft(model)

    def add_log(self, text: str) -> None:
        """A line of the log of what the window does. The one of a run is in Runs."""
        self.problem.appendPlainText(text)
        self.runs.logged()

    def show_problem(self, text: str) -> None:
        self.problem.appendPlainText(text)
        self.tabs.setTabVisible(self.tabs.indexOf(self.problem), True)
        if self._flow is None:
            self.canvas.show_text("This pipeline cannot be read. “Problem” says why.")

    def forget_problem(self) -> None:
        self.problem.clear()
        self.tabs.setTabVisible(self.tabs.indexOf(self.problem), False)

    def start_again(self) -> None:
        """Show it before a run, without what the last one left."""
        self.states = {}
        self.runs.follow()
        self._draw()

    def show_cancelled(self) -> None:
        for task, state in self.states.items():
            if state == "running":
                self.states[task] = "not_run"
        self._draw()

    def _draw(self) -> None:
        if self._flow is not None:
            self.canvas.draw(self._flow, self.states)

    def show_task(self, told: tuple) -> None:
        """What the run says about a task: its state is the second thing."""
        self.states[told[0]] = told[1]
        self.runs.went_on()
        self._draw()
