"""What a run did: its numbers, and a row for each table."""

from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QFrame,
    QHBoxLayout,
    QHeaderView,
    QTreeWidget,
    QTreeWidgetItem,
    QVBoxLayout,
    QWidget,
)

from debussy.application.history import Step, movements
from debussy.interface.gui.drawing.flow import WAITING, Box, movement_title, step_title
from debussy.interface.gui.drawing.steps import SAYS
from debussy.interface.gui.pages.runs import words
from debussy.interface.gui.widgets import small_text, title_label
from debussy.orchestrator.local import RunResult, TaskRun, TaskState

_COLUMNS = ("Table", "Rows read", "Rows written", "Time", "State")


class _Number(QFrame):
    """A number of the run, with what it is."""

    def __init__(self, name: str) -> None:
        super().__init__()
        self.setFrameShape(QFrame.Shape.StyledPanel)
        layout = QVBoxLayout(self)
        layout.addWidget(small_text(name))
        self.value = title_label("", 5)
        self.about = small_text()
        layout.addWidget(self.value)
        layout.addWidget(self.about)

    def say(self, value: str, about: str = "") -> None:
        self.value.setText(value or "—")
        self.about.setText(about)


def _state(tasks: list[TaskRun], goes_on: bool) -> str:
    """What to say of the tasks. A run that goes on did not get to some of them yet."""
    states = {
        task.task_id: task.state.value
        for task in tasks
        if not (goes_on and task.state is TaskState.NOT_RUN)
    }
    found = Box("", "", [task.task_id for task in tasks]).state(states)
    return SAYS[found] if found != WAITING else ""


def _compared(result: RunResult, last: RunResult | None) -> str:
    """How long it took next to ``last``, the run before it that worked."""
    if last is None or result.state != "success":
        return ""
    more = words.seconds_of(result) - words.seconds_of(last)
    return f"{words.duration(abs(more))} {'more' if more > 0 else 'less'} than the last one"


class Summary(QWidget):
    def __init__(self) -> None:
        super().__init__()
        names = ("Duration", "Rows read", "Rows written", "Tasks")
        self.numbers = {name: _Number(name) for name in names}
        row = QHBoxLayout()
        for number in self.numbers.values():
            row.addWidget(number, stretch=1)
        self.tables = QTreeWidget()
        self.tables.setHeaderLabels(list(_COLUMNS))
        header = self.tables.header()
        header.setStretchLastSection(False)
        header.setSectionResizeMode(0, QHeaderView.ResizeMode.Stretch)
        for column in range(1, len(_COLUMNS)):
            header.setSectionResizeMode(column, QHeaderView.ResizeMode.ResizeToContents)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 6, 0, 0)
        layout.addLayout(row)
        layout.addWidget(self.tables, stretch=1)
        layout.addWidget(
            small_text("A step that does not count its rows has no number.")
        )

    def show_run(self, result: RunResult, last: RunResult | None) -> None:
        done = sum(task.state is TaskState.SUCCESS for task in result.tasks)
        tries = sum(max(task.attempts - 1, 0) for task in result.tasks)
        again = f"{tries} more tries" if tries != 1 else "1 more try"
        self.numbers["Duration"].say(
            words.duration(words.seconds_of(result)), _compared(result, last)
        )
        self.numbers["Rows read"].say(words.count(words.rows_read(result)))
        self.numbers["Rows written"].say(words.count(words.rows_written(result)))
        self.numbers["Tasks"].say(
            f"{done} of {len(result.tasks)}", again if tries else ""
        )
        rows = range(self.tables.topLevelItemCount())
        items = [self.tables.topLevelItem(row) for row in rows]
        open_ones = {item.text(0) for item in items if item and item.isExpanded()}
        self.tables.clear()
        goes_on = result.ended_at is None
        for movement in movements(result):
            title = movement_title(movement.name)
            item = self._item(title, movement, goes_on)
            self.tables.addTopLevelItem(item)
            for step in movement.steps:
                item.addChild(self._item(step_title(step.name), step, goes_on))
            wrong = any(
                task.state in (TaskState.FAILED, TaskState.CANCELLED)
                for task in movement.tasks
            )
            item.setExpanded(wrong or title in open_ones)

    @staticmethod
    def _item(title: str, step: Step, goes_on: bool) -> QTreeWidgetItem:
        ran = any(task.started_at for task in step.tasks)
        item = QTreeWidgetItem(
            [
                title,
                words.count(step.rows_read),
                words.count(step.rows_written),
                words.duration(step.seconds) if ran else "",
                _state(step.tasks, goes_on),
            ]
        )
        for column in (1, 2, 3):
            item.setTextAlignment(
                column, Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter
            )
        errors = "\n".join(task.error for task in step.tasks if task.error)
        if errors:
            item.setToolTip(4, errors)
        return item
