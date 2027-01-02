"""When each step of a run began and ended."""

import datetime as dt
from dataclasses import dataclass

from PySide6.QtCore import QRectF, QSize, Qt
from PySide6.QtGui import QColor, QFontMetrics, QPainter, QPalette
from PySide6.QtWidgets import QHBoxLayout, QLabel, QScrollArea, QVBoxLayout, QWidget

from debussy.application.history import Step, movements
from debussy.interface.gui.drawing.flow import movement_title, step_title
from debussy.interface.gui.pages.runs import words
from debussy.interface.gui.theme import is_dark
from debussy.interface.gui.widgets import small_text
from debussy.orchestrator.local import RunResult, TaskState

_ROW, _TOP, _EDGE = 24, 30, 12
_LABELS, _TIMES = 230, 90
_BAR = 12
_SMALLEST = 3
#: The part of the longest task of a step that another one takes at least, to show.
_SHOWN = 0.05
PREPARE, COPY, WRITE, STOPPED = "Prepare", "Copy from the source", "Write", "Stopped"
_KINDS = {
    "CreateOrUpdateRawTablePhrase": PREPARE,
    "IngestionSourceToRawVaultStoragePhrase": COPY,
}
#: Kind -> its color with light colors, and with dark ones.
_COLORS = {
    PREPARE: ("#8d99a6", "#8d99a6"),
    COPY: ("#3c78c3", "#6ba3e8"),
    WRITE: ("#2c8a57", "#55b583"),
    STOPPED: ("#b3261e", "#ff9a92"),
}


@dataclass(frozen=True)
class Bar:
    """A step, in seconds from the start of the run."""

    label: str
    #: When its tasks began and ended. The ones of other steps may run between them.
    parts: list[tuple[float, float]]
    seconds: float
    #: ``None`` for a movement, whose steps are in the next bars.
    kind: str | None

    @property
    def end(self) -> float:
        return max(end for _, end in self.parts)


def _kind(step: Step) -> str:
    stopped = (TaskState.FAILED, TaskState.CANCELLED)
    if any(task.state in stopped for task in step.tasks):
        return STOPPED
    return _KINDS.get(step.name, WRITE)


def bars(result: RunResult, now: dt.datetime | None = None) -> list[Bar]:
    """The steps that ran, by movement. One with a single step is a single bar."""
    found = []
    if result.started_at is None:
        return found
    begin = result.started_at

    def bar(label: str, step: Step, kind: str | None) -> Bar:
        last = result.ended_at or now or dt.datetime.now(dt.UTC)
        parts = [
            (
                (task.started_at - begin).total_seconds(),
                ((task.ended_at or last) - begin).total_seconds(),
            )
            for task in step.tasks
            if task.started_at
        ]
        seconds = sum(end - start for start, end in parts)
        if kind is None:
            parts = [(min(start for start, _ in parts), max(end for _, end in parts))]
        # A task that does next to nothing would show as if it took a while.
        longest = max(end - start for start, end in parts)
        parts = [(a, b) for a, b in parts if b - a >= longest * _SHOWN]
        return Bar(label, parts, seconds, kind)

    for movement in movements(result):
        title = movement_title(movement.name)
        ran = [step for step in movement.steps if step.started_at]
        if len(ran) == 1:
            found.append(bar(title, ran[0], _kind(ran[0])))
        elif ran:
            whole = Step(movement.name, [task for step in ran for task in step.tasks])
            found.append(bar(title, whole, None))
            found += [bar(step_title(step.name), step, _kind(step)) for step in ran]
    return found


class _Chart(QWidget):
    """Draws the bars, as wide as its place."""

    def __init__(self) -> None:
        super().__init__()
        self.setBackgroundRole(QPalette.ColorRole.Base)
        self.setAutoFillBackground(True)
        self.bars: list[Bar] = []
        self.total = 0.0

    def show_bars(self, found: list[Bar], total: float) -> None:
        self.bars = found
        # A run of no time at all still has a scale.
        self.total = max([total, 0.1, *(bar.end for bar in found)])
        self.setMinimumSize(self.sizeHint())
        self.update()

    def sizeHint(self) -> QSize:
        return QSize(
            _LABELS + _TIMES + 300, _TOP + _ROW * max(len(self.bars), 1) + _EDGE
        )

    def paintEvent(self, event) -> None:
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        palette = self.palette()
        text = palette.color(QPalette.ColorRole.Text)
        muted = palette.color(QPalette.ColorRole.PlaceholderText)
        line = QColor(text)
        line.setAlpha(40)
        wide = (self.width() - _LABELS - _TIMES) / self.total
        bottom = _TOP + _ROW * len(self.bars)
        for second, says in words.scale(self.total):
            x = _LABELS + second * wide
            painter.setPen(line)
            painter.drawLine(round(x), _TOP - 6, round(x), bottom)
            painter.setPen(muted)
            painter.drawText(round(x) - 2, _TOP - 11, says)
        normal, bold = painter.font(), painter.font()
        bold.setBold(True)
        dark = is_dark(palette)
        alone = not any(bar.kind is None for bar in self.bars)
        for row, bar in enumerate(self.bars):
            top = _TOP + row * _ROW
            painter.setFont(bold if bar.kind is None else normal)
            left = _EDGE if bar.kind is None or alone else 2 * _EDGE
            metrics = QFontMetrics(painter.font())
            label = metrics.elidedText(
                bar.label, Qt.TextElideMode.ElideRight, _LABELS - left - 8
            )
            painter.setPen(text)
            middle = top + (_ROW + metrics.ascent() - metrics.descent()) // 2
            painter.drawText(left, middle, label)
            high = _BAR if bar.kind else _BAR // 2
            color = line if bar.kind is None else QColor(_COLORS[bar.kind][dark])
            painter.setPen(Qt.PenStyle.NoPen)
            painter.setBrush(color)
            place = QRectF()
            for start, end in bar.parts:
                place = QRectF(
                    _LABELS + start * wide,
                    top + (_ROW - high) / 2,
                    max((end - start) * wide, _SMALLEST),
                    high,
                )
                painter.drawRoundedRect(place, 2, 2)
            painter.setFont(normal)
            painter.setPen(muted)
            painter.drawText(
                round(place.right()) + 8, middle, words.duration(bar.seconds)
            )
        painter.end()


class Timeline(QWidget):
    def __init__(self) -> None:
        super().__init__()
        self.legend = QHBoxLayout()
        self.chart = _Chart()
        area = QScrollArea(widgetResizable=True)
        area.setWidget(self.chart)
        self.longest = small_text()
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 6, 0, 0)
        layout.addLayout(self.legend)
        layout.addWidget(area, stretch=1)
        layout.addWidget(self.longest)
        self._kinds: dict[str, QLabel] = {}
        for kind in _COLORS:
            label = self._kinds[kind] = QLabel()
            self.legend.addWidget(label)
        self.legend.addStretch()

    def show_run(self, result: RunResult) -> None:
        found = bars(result)
        total = words.seconds_of(result)
        self.chart.show_bars(found, total)
        dark, kinds = is_dark(self.palette()), {bar.kind for bar in found}
        for kind, label in self._kinds.items():
            color = _COLORS[kind][dark]
            label.setText(f'<span style="color: {color}">■</span> {kind}')
            label.setVisible(kind in kinds)
        self.longest.setText(_longest(found, total))


def _longest(found: list[Bar], total: float) -> str:
    steps, title = [], ""
    for bar in found:
        if bar.kind is None:
            title = bar.label
            continue
        steps.append((bar.seconds, bar.label, title))
    if not steps:
        return "No step ran."
    seconds, label, title = max(steps)
    of = f" of {title}" if title else ""
    return (
        f"The longest step is “{label}”{of}: {words.duration(seconds)} of "
        f"{words.duration(total)}. On this machine the steps run one at a time."
    )
