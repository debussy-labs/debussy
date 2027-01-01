"""The drawing of a pipeline."""

from collections.abc import Mapping

from PySide6.QtCore import QPointF, QRectF, Qt
from PySide6.QtGui import QColor, QFont, QPainter, QPainterPath, QPen, QPolygonF
from PySide6.QtWidgets import QGraphicsScene, QGraphicsView

from debussy.interface.gui.flow import WAITING, Box, Flow

_WIDTH, _HEIGHT = 180, 52
_GAP_X, _GAP_Y = 46, 34
_MARGIN, _TITLE = 16, 26
_ARROW = 7
_ZOOM = 1.15
#: The colors of a box are its own, and do not follow the theme of the system.
_BACKGROUND, _LANE, _LINE, _TEXT, _MUTED = (
    QColor("#f7f8fa"),
    QColor("#ffffff"),
    QColor("#9aa5b1"),
    QColor("#1d2733"),
    QColor("#5c6b7a"),
)
#: State -> the color of the box, and what it says, since a color alone is not enough.
STATES = {
    WAITING: (QColor("#eef1f5"), ""),
    "running": (QColor("#cfe2ff"), "Running"),
    "success": (QColor("#cdeed6"), "Done"),
    "failed": (QColor("#f8cfcf"), "Failed"),
    "upstream_failed": (QColor("#f4e3c3"), "Not run"),
    "not_run": (QColor("#f4e3c3"), "Not run"),
    "skipped": (QColor("#e3e6ea"), "Skipped"),
}


class Canvas(QGraphicsView):
    """Draws a ``Flow``, and the states of its tasks. The wheel zooms, a drag moves."""

    def __init__(self) -> None:
        super().__init__()
        self.setScene(QGraphicsScene(self))
        self.setRenderHint(QPainter.RenderHint.Antialiasing)
        self.setDragMode(QGraphicsView.DragMode.ScrollHandDrag)
        self.setTransformationAnchor(QGraphicsView.ViewportAnchor.AnchorUnderMouse)
        self.setBackgroundBrush(_BACKGROUND)
        self._flow: Flow | None = None
        self._zoomed = False

    def show_text(self, text: str) -> None:
        """A message in place of the drawing."""
        self._flow = None
        self.scene().clear()
        self._text(text, 0, 0, 11, _MUTED)
        self._fit()

    def draw(self, flow: Flow, states: Mapping[str, str]) -> None:
        if flow is not self._flow:
            self._zoomed = False
        self._flow = flow
        scene = self.scene()
        scene.clear()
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
            scene.addPath(path, QPen(QColor("#dde2e8")), _LANE).setZValue(-2)
            self._text(lane.title, _MARGIN - 4, top + 3, 10, _TEXT, bold=True)
            for box in lane.boxes:
                self._box(box, places[box.id], box.state(states))
            top += height + _GAP_Y / 2
        for start, end in flow.arrows:
            self._arrow(places[start], places[end])
        scene.setSceneRect(scene.itemsBoundingRect().adjusted(-20, -20, 20, 20))
        self._fit()

    def _box(self, box: Box, place: QRectF, state: str) -> None:
        color, says = STATES[state]
        path = QPainterPath()
        path.addRoundedRect(place, 7, 7)
        item = self.scene().addPath(path, QPen(_LINE), color)
        item.setToolTip("\n".join(task.rpartition(".")[2] for task in box.tasks))
        count = f"{len(box.tasks)} task{'s' if len(box.tasks) != 1 else ''}"
        self._text(box.title, place.x() + 6, place.y() + 5, 9, _TEXT)
        below = f"{says} · {count}" if says else count
        self._text(below, place.x() + 6, place.y() + 25, 8, _MUTED)

    def _text(
        self,
        text: str,
        x: float,
        y: float,
        size: int,
        color: QColor,
        bold: bool = False,
    ) -> None:
        font = QFont(self.font().family(), size)
        font.setBold(bold)
        item = self.scene().addText(text, font)
        item.setDefaultTextColor(color)
        item.setPos(x, y)
        item.setAcceptedMouseButtons(Qt.MouseButton.NoButton)

    def _arrow(self, start: QRectF, end: QRectF) -> None:
        a = QPointF(start.right(), start.center().y())
        b = QPointF(end.left(), end.center().y())
        bend = max(_GAP_X / 2, abs(b.x() - a.x()) / 3)
        path = QPainterPath(a)
        path.cubicTo(a + QPointF(bend, 0), b - QPointF(bend, 0), b)
        self.scene().addPath(path, QPen(_LINE, 1.5)).setZValue(-1)
        head = QPolygonF(
            [b, b + QPointF(-_ARROW, -_ARROW / 2), b + QPointF(-_ARROW, _ARROW / 2)]
        )
        self.scene().addPolygon(head, QPen(_LINE), _LINE)

    def _fit(self) -> None:
        """Show it all, but no larger than its size, until the user zooms."""
        if self._zoomed:
            return
        found = self.scene().itemsBoundingRect().adjusted(-20, -20, 20, 20)
        self.scene().setSceneRect(found)
        self.resetTransform()
        view = self.viewport().rect()
        scale = min(view.width() / found.width(), view.height() / found.height(), 1.0)
        self.scale(scale, scale)
        self.centerOn(found.center())

    def resizeEvent(self, event) -> None:
        super().resizeEvent(event)
        if self.scene().items():
            self._fit()

    def wheelEvent(self, event) -> None:
        self._zoomed = True
        factor = _ZOOM if event.angleDelta().y() > 0 else 1 / _ZOOM
        self.scale(factor, factor)
