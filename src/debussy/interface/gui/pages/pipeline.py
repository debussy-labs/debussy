"""The pipeline that is open: what the user can do with it, its drawing and its runs."""

from collections.abc import Sequence
from pathlib import Path

from PySide6.QtGui import QAction, QFontDatabase
from PySide6.QtWidgets import (
    QHBoxLayout,
    QPlainTextEdit,
    QTableWidget,
    QTableWidgetItem,
    QTabWidget,
    QToolButton,
    QVBoxLayout,
    QWidget,
)

from debussy.application.modeling.diagram import Diagram
from debussy.interface.gui.drawing.flow import Flow, flow
from debussy.interface.gui.drawing.steps import SAYS, Steps
from debussy.interface.gui.pages.model import DiagramPanel
from debussy.interface.gui.widgets import small_text, title_label

_COLUMNS = ("Movement", "Step", "State", "Seconds", "Error")


class PipelinePage(QWidget):
    """A pipeline, with the ``actions`` on it next to its name."""

    def __init__(self, actions: Sequence[QAction]) -> None:
        super().__init__()
        self._flow: Flow | None = None
        #: Task -> its row in the steps.
        self._rows: dict[str, int] = {}
        self.states: dict[str, str] = {}
        #: The pipeline that shows, and the logs of the ones that showed before.
        self._path: Path | None = None
        self._logs: dict[Path | None, str] = {}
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
        self.model = DiagramPanel()
        self.tabs = QTabWidget()
        for widget, title in (
            (self.canvas, "Flow"),
            (self.model, "Model"),
            (self.tasks, "Steps"),
            (self.log, "Log"),
        ):
            self.tabs.addTab(widget, title)
        self.show_model(None)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addLayout(header)
        layout.addWidget(self.tabs, stretch=1)

    def show_name(self, path: Path, name: str, about: str) -> None:
        """Start to show the pipeline ``path``, with the log that it had."""
        self._logs[self._path] = self.log.toPlainText()
        self._path = path
        self.log.setPlainText(self._logs.get(path, ""))
        self.name.setText(name)
        self.about.setText(about)
        self.canvas.show_text("Reading the pipeline...")

    def clear(self) -> None:
        self._flow, self.states = None, {}
        self.show_model(None)
        self.tasks.setRowCount(0)

    def show_plans(self, plans: Sequence[dict]) -> None:
        """Draw the pipeline from its plans, as data."""
        lanes, arrows = [], []
        for plan in plans:
            drawn = flow(plan)
            lanes += drawn.lanes
            arrows += drawn.arrows
        self._flow = Flow(lanes, arrows)
        self._list_tasks()
        self._draw()

    def show_model(self, model: Diagram | None) -> None:
        """Draw the tables that the pipeline writes, when it declares a model."""
        self.tabs.setTabVisible(self.tabs.indexOf(self.model), model is not None)
        if model is not None:
            self.model.show_diagram(model)

    def show_problem(self, text: str) -> None:
        self.log.appendPlainText(text)
        if self._flow is None:
            self.canvas.show_text("This pipeline cannot be read. The log says why.")

    def start_again(self) -> None:
        """Show it before a run, without what the last one left."""
        self.states = {}
        self._list_tasks()
        self._draw()

    def show_cancelled(self) -> None:
        for task, state in self.states.items():
            if state == "running":
                self.states[task] = "not_run"
        self._draw()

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

    def show_task(self, told: tuple) -> None:
        """What the run says about a task: its state, and its time and error at the end."""
        task, state, seconds, error = told
        self.states[task] = state
        row = self._rows[task]
        shown = (SAYS[state], "" if seconds is None else f"{seconds:.1f}", error)
        for column, text in enumerate(shown, start=2):
            self.tasks.setItem(row, column, QTableWidgetItem(text or ""))
        self._draw()
