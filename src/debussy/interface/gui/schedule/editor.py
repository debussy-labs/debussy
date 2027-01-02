"""The editor of a schedule."""

import datetime as dt
from itertools import islice

from PySide6.QtCore import QTime, Signal
from PySide6.QtGui import QPalette
from PySide6.QtWidgets import (
    QComboBox,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QSpinBox,
    QTimeEdit,
    QToolButton,
    QVBoxLayout,
    QWidget,
)

from debussy.interface.gui.schedule import cron
from debussy.interface.gui.schedule.cron import Every, Schedule
from debussy.interface.gui.widgets import small_text

#: The week from Monday, each day with its number in a cron expression.
_WEEK = (
    *(("Mon", 1), ("Tue", 2), ("Wed", 3), ("Thu", 4)),
    *(("Fri", 5), ("Sat", 6), ("Sun", 0)),
)
_SHOWN_RUNS = 3


def _mark(button: QToolButton) -> None:
    """Show if ``button`` is chosen, which the style hardly does in a dark theme."""
    palette = QPalette()
    if button.isChecked():
        role = QPalette.ColorRole
        palette.setColor(role.Button, button.palette().color(role.Highlight))
        palette.setColor(role.ButtonText, button.palette().color(role.HighlightedText))
    button.setPalette(palette)


class ScheduleEditor(QWidget):
    """A schedule by its parts, or as a cron expression, with its next runs.

    The expression follows the parts, and the parts follow an expression that they can
    say.
    """

    changed = Signal()

    def __init__(self, expression: str = "@daily") -> None:
        super().__init__()
        self.every = QComboBox()
        self.every.addItems([str(item) for item in Every])
        self.minute = QSpinBox(minimum=0, maximum=59, prefix="at minute ")
        self.day = QSpinBox(minimum=1, maximum=31, prefix="on day ")
        self.day.setToolTip("A month without this day has no run")
        self.time = QTimeEdit()
        self.time.setDisplayFormat("HH:mm")
        self.weekdays = {}
        for name, number in _WEEK:
            button = QToolButton()
            button.setText(name)
            button.setCheckable(True)
            button.toggled.connect(self._from_parts)
            self.weekdays[number] = button
        self._at = QLabel("at")
        parts = QHBoxLayout()
        parts.addWidget(self.every)
        for widget in (
            *self.weekdays.values(),
            *(self.day, self._at, self.time, self.minute),
        ):
            parts.addWidget(widget)
        parts.addStretch()
        self.cron = QLineEdit()
        self.cron.setToolTip(
            "minute, hour, day of the month, month and day of the week.\n"
            "* is every one, 1-5 a range, 1,15 a list and */10 one in each 10."
        )
        self._label = QLabel("Cron")
        line = QHBoxLayout()
        line.addWidget(self._label)
        line.addWidget(self.cron)
        self.preview = small_text()
        self.preview.setWordWrap(True)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addLayout(parts)
        layout.addLayout(line)
        layout.addWidget(self.preview)
        self.every.activated.connect(self._from_parts)
        for widget in (self.minute, self.day):
            widget.valueChanged.connect(self._from_parts)
        self.time.timeChanged.connect(self._from_parts)
        self.cron.textEdited.connect(self._from_cron)
        self.value = expression

    @property
    def value(self) -> str:
        """The cron expression, a preset such as ``@daily``, or ``none``."""
        return self.cron.text().strip() or cron.NONE

    @value.setter
    def value(self, expression: str) -> None:
        self.cron.setText(expression)
        self._from_cron()

    def _from_parts(self, *_) -> None:
        """Write the expression of the parts."""
        every = Every(self.every.currentText())
        if every is not Every.CUSTOM:
            time = self.time.time()
            weekdays = tuple(
                day for day, button in self.weekdays.items() if button.isChecked()
            )
            minute = self.minute.value() if every is Every.HOUR else time.minute()
            if every is Every.WEEK and not weekdays:
                weekdays = (1,)
            found = Schedule(every, minute, time.hour(), weekdays, self.day.value())
            self.cron.setText(found.expression())
            self._show_parts(found)
        else:
            if self.value == cron.NONE:
                self.cron.setText("0 0 * * *")
            self.cron.setText(cron.PRESETS.get(self.value, self.value))
            self._show_parts(Schedule(every))
            self.cron.setFocus()
        self._preview()

    def _from_cron(self, *_) -> None:
        """Show the parts of the expression."""
        try:
            found = cron.read(self.value)
        except ValueError:
            found = None
        self._show_parts(found or Schedule(Every.CUSTOM))
        self._preview()

    def _show_parts(self, found: Schedule) -> None:
        every = found.every
        widgets = (self.every, self.minute, self.day, self.time)
        for widget in (*widgets, *self.weekdays.values()):
            widget.blockSignals(True)
        self.every.setCurrentText(every)
        if every is Every.HOUR:
            self.minute.setValue(found.minute)
        if every in (Every.DAY, Every.WEEK, Every.MONTH):
            self.time.setTime(QTime(found.hour, found.minute))
        if every is Every.MONTH:
            self.day.setValue(found.day)
        for number, button in self.weekdays.items():
            if every is Every.WEEK:
                button.setChecked(number in found.weekdays)
            _mark(button)
            button.setVisible(every is Every.WEEK)
        for widget in (*widgets, *self.weekdays.values()):
            widget.blockSignals(False)
        self.minute.setVisible(every is Every.HOUR)
        self.day.setVisible(every is Every.MONTH)
        for widget in (self.time, self._at):
            widget.setVisible(every in (Every.DAY, Every.WEEK, Every.MONTH))
        for widget in (self.cron, self._label):
            widget.setVisible(every is not Every.NEVER)

    def _preview(self) -> None:
        self.preview.setText(self._next())
        self.changed.emit()

    def _next(self) -> str:
        """What the orchestrator will do with the schedule."""
        if self.value == cron.NONE:
            return "No schedule: run it here, or with debussy run."
        now = dt.datetime.now(dt.UTC)
        try:
            runs = list(islice(cron.next_runs(self.value, now), _SHOWN_RUNS))
        except ValueError as error:
            return f"{error}."
        if not runs:
            return "It never runs: no month has this day."
        shown = ", ".join(f"{run:%a %Y-%m-%d %H:%M}" for run in runs)
        return f"Next runs on Airflow, in UTC: {shown}"
