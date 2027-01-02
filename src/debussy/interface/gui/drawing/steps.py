"""The drawing of a pipeline."""

from collections.abc import Mapping
from types import MappingProxyType

from PySide6.QtCore import QPointF, QRectF
from PySide6.QtGui import QColor, QPainterPath, QPen, QPolygonF

from debussy.interface.gui.drawing.flow import WAITING, Box, Flow
from debussy.interface.gui.drawing.view import View

_WIDTH, _HEIGHT = 180, 52
_GAP_X, _GAP_Y = 46, 34
_MARGIN, _TITLE = 16, 26
_ARROW = 7
#: State -> what the box says, since a color alone is not enough.
SAYS = {
    WAITING: "",
    "running": "Running",
    "success": "Done",
    "failed": "Failed",
    "cancelled": "Cancelled",
    "upstream_failed": "Not run",
    "not_run": "Not run",
    "skipped": "Skipped",
}


#: State -> the color of its boxes, with light colors and with dark ones.
_LIGHT = {
    WAITING: "#eef1f5",
    "running": "#cfe2ff",
    "success": "#cdeed6",
    "failed": "#f8cfcf",
    "cancelled": "#f4e3c3",
    "upstream_failed": "#f4e3c3",
    "not_run": "#f4e3c3",
    "skipped": "#e3e6ea",
}
_DARK = {
    WAITING: "#363b42",
    "running": "#24497a",
    "success": "#25533a",
    "failed": "#702d2d",
    "cancelled": "#5c4a22",
    "upstream_failed": "#5c4a22",
    "not_run": "#5c4a22",
    "skipped": "#454b53",
}


class Steps(View):
    """Draws a ``Flow``, and the states of its tasks."""

    # Here, since Qt calls ``draw_again`` while it makes the widget.
    _flow: Flow | None = None
    _states: Mapping[str, str] = MappingProxyType({})

    def draw_again(self) -> None:
        if self._flow is not None:
            self.draw(self._flow, self._states)

    def draw(self, flow: Flow, states: Mapping[str, str]) -> None:
        is_new = flow is not self._flow
        self._flow = flow
        self._states = dict(states)
        colors = self.colors
        scene = self.scene()
        self.start(is_new)
        places: dict[str, QRectF] = {}
        columns = max(
            (box.column for lane in flow.lanes for box in lane.boxes), default=0
        )
        width = 2 * _MARGIN + (columns + 1) * (_WIDTH + _GAP_X) - _GAP_X
        top = 0.0
        for lane in flow.lanes:
            # Two boxes of one column go one below the other.
            rows: dict[int, int] = {}
            for box in lane.boxes:
                row = rows.get(box.column, 0)
                rows[box.column] = row + 1
                places[box.id] = QRectF(
                    _MARGIN + box.column * (_WIDTH + _GAP_X),
                    top + _TITLE + _MARGIN / 2 + row * (_HEIGHT + 10),
                    _WIDTH,
                    _HEIGHT,
                )
            height = _TITLE + _MARGIN * 1.5 + max(rows.values()) * (_HEIGHT + 10) - 10
            path = QPainterPath()
            path.addRoundedRect(QRectF(0, top, width, height), 8, 8)
            scene.addPath(
                path, QPen(QColor(colors.border)), QColor(colors.panel)
            ).setZValue(-2)
            self.add_text(lane.title, _MARGIN - 4, top + 3, 10, colors.text, bold=True)
            for box in lane.boxes:
                self._box(box, places[box.id], box.state(states))
            top += height + _GAP_Y / 2
        for start, end in flow.arrows:
            self._arrow(places[start], places[end])
        scene.setSceneRect(scene.itemsBoundingRect().adjusted(-20, -20, 20, 20))
        self.fit()

    def _box(self, box: Box, place: QRectF, state: str) -> None:
        colors, says = self.colors, SAYS[state]
        color = (_DARK if self.is_dark else _LIGHT)[state]
        path = QPainterPath()
        path.addRoundedRect(place, 7, 7)
        item = self.scene().addPath(path, QPen(QColor(colors.line)), QColor(color))
        item.setToolTip("\n".join(task.rpartition(".")[2] for task in box.tasks))
        count = f"{len(box.tasks)} task{'s' if len(box.tasks) != 1 else ''}"
        self.add_text(box.title, place.x() + 6, place.y() + 5, 9, colors.text)
        below = f"{says} · {count}" if says else count
        self.add_text(below, place.x() + 6, place.y() + 25, 8, colors.muted)

    def _arrow(self, start: QRectF, end: QRectF) -> None:
        a = QPointF(start.right(), start.center().y())
        b = QPointF(end.left(), end.center().y())
        bend = max(_GAP_X / 2, abs(b.x() - a.x()) / 3)
        path = QPainterPath(a)
        path.cubicTo(a + QPointF(bend, 0), b - QPointF(bend, 0), b)
        line = QColor(self.colors.line)
        self.scene().addPath(path, QPen(line, 1.5)).setZValue(-1)
        head = QPolygonF(
            [b, b + QPointF(-_ARROW, -_ARROW / 2), b + QPointF(-_ARROW, _ARROW / 2)]
        )
        self.scene().addPolygon(head, QPen(line), line)
