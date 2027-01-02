"""The drawing of a pipeline."""

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from PySide6.QtCore import QEvent, QPoint, QPointF, QRectF, Qt
from PySide6.QtGui import (
    QColor,
    QFont,
    QNativeGestureEvent,
    QPainter,
    QPainterPath,
    QPen,
    QPolygonF,
)
from PySide6.QtWidgets import (
    QFrame,
    QGraphicsScene,
    QGraphicsView,
    QHBoxLayout,
    QToolButton,
)

from debussy.interface.gui.flow import WAITING, Box, Flow
from debussy.interface.gui.theme import is_dark

_WIDTH, _HEIGHT = 180, 52
_GAP_X, _GAP_Y = 46, 34
_MARGIN, _TITLE = 16, 26
_ARROW = 7
#: What a button or a turn of the wheel does to the size, and the largest size.
_ZOOM, _LARGEST = 1.15, 3.0
#: What Qt says of one turn of the wheel. A touchpad says less, many times.
_TURN = 120
#: The part of the drawing that a button moves by.
_STEP = 0.25
#: What is left free around the drawing, so that no scroll bar shows.
_EDGE = 4
#: State -> what the box says, since a color alone is not enough.
SAYS = {
    WAITING: "",
    "running": "Running",
    "success": "Done",
    "failed": "Failed",
    "upstream_failed": "Not run",
    "not_run": "Not run",
    "skipped": "Skipped",
}


@dataclass(frozen=True)
class _Colors:
    background: str
    lane: str
    border: str
    line: str
    text: str
    muted: str
    #: State -> the color of its boxes.
    states: Mapping[str, str]


_LIGHT = _Colors(
    *("#f7f8fa", "#ffffff", "#dde2e8", "#9aa5b1", "#1d2733", "#5c6b7a"),
    {
        WAITING: "#eef1f5",
        "running": "#cfe2ff",
        "success": "#cdeed6",
        "failed": "#f8cfcf",
        "upstream_failed": "#f4e3c3",
        "not_run": "#f4e3c3",
        "skipped": "#e3e6ea",
    },
)
_DARK = _Colors(
    *("#1b1d21", "#25282d", "#3d434b", "#7d8894", "#e6e8eb", "#b4bcc5"),
    {
        WAITING: "#363b42",
        "running": "#24497a",
        "success": "#25533a",
        "failed": "#702d2d",
        "upstream_failed": "#5c4a22",
        "not_run": "#5c4a22",
        "skipped": "#454b53",
    },
)


class Canvas(QGraphicsView):
    """Draws a ``Flow``, and the states of its tasks.

    The wheel, a pinch and the buttons zoom, and a drag and the buttons move. The drawing
    is never smaller than what shows it all, nor out of sight.
    """

    # Here, since Qt calls ``changeEvent`` while it makes the widget.
    _flow: Flow | None = None
    _states: Mapping[str, str] = MappingProxyType({})
    _message = ""
    _zoomed = False

    def __init__(self) -> None:
        super().__init__()
        self.setScene(QGraphicsScene(self))
        self.setRenderHint(QPainter.RenderHint.Antialiasing)
        self.setDragMode(QGraphicsView.DragMode.ScrollHandDrag)
        self.setTransformationAnchor(QGraphicsView.ViewportAnchor.AnchorUnderMouse)
        self.buttons: dict[str, QToolButton] = {}
        self.bar = self._add_buttons()
        for bar in (self.horizontalScrollBar(), self.verticalScrollBar()):
            bar.rangeChanged.connect(self._enable)
            bar.valueChanged.connect(self._enable)

    def _add_buttons(self) -> QFrame:
        """The buttons over the drawing, for who has no wheel."""
        frame = QFrame(self)
        frame.setFrameShape(QFrame.Shape.StyledPanel)
        frame.setAutoFillBackground(True)
        row = QHBoxLayout(frame)
        row.setContentsMargins(4, 4, 4, 4)
        row.setSpacing(2)
        for name, text, act in (
            ("Move to the left", "←", lambda: self.move_by(-1, 0)),
            ("Move up", "↑", lambda: self.move_by(0, -1)),
            ("Move down", "↓", lambda: self.move_by(0, 1)),
            ("Move to the right", "→", lambda: self.move_by(1, 0)),
            ("Zoom out", "−", lambda: self.zoom(1 / _ZOOM)),
            ("Zoom in", "+", lambda: self.zoom(_ZOOM)),
            ("Show it all", "Fit", self.show_all),
        ):
            button = QToolButton()
            button.setText(text)
            button.setToolTip(name)
            button.setAccessibleName(name)
            button.setAutoRaise(True)
            button.setAutoRepeat(name != "Show it all")
            button.clicked.connect(act)
            row.addWidget(button)
            self.buttons[name] = button
        frame.hide()
        return frame

    @property
    def _colors(self) -> _Colors:
        return _DARK if is_dark(self.palette()) else _LIGHT

    def changeEvent(self, event) -> None:
        """Draw it again when the theme changes."""
        super().changeEvent(event)
        if event.type() is not QEvent.Type.PaletteChange:
            return
        if self._flow is not None:
            self.draw(self._flow, self._states)
        elif self._message:
            self.show_text(self._message)

    def show_text(self, text: str) -> None:
        """A message in place of the drawing."""
        self._flow = None
        self._message = text
        self._zoomed = False
        self.bar.hide()
        self.setBackgroundBrush(QColor(self._colors.background))
        self.scene().clear()
        self._text(text, 0, 0, 11, self._colors.muted)
        self._fit()

    def draw(self, flow: Flow, states: Mapping[str, str]) -> None:
        if flow is not self._flow:
            self._zoomed = False
        self._flow = flow
        self.bar.show()
        self._states = dict(states)
        colors = self._colors
        self.setBackgroundBrush(QColor(colors.background))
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
            scene.addPath(
                path, QPen(QColor(colors.border)), QColor(colors.lane)
            ).setZValue(-2)
            self._text(lane.title, _MARGIN - 4, top + 3, 10, colors.text, bold=True)
            for box in lane.boxes:
                self._box(box, places[box.id], box.state(states))
            top += height + _GAP_Y / 2
        for start, end in flow.arrows:
            self._arrow(places[start], places[end])
        scene.setSceneRect(scene.itemsBoundingRect().adjusted(-20, -20, 20, 20))
        self._fit()

    def _box(self, box: Box, place: QRectF, state: str) -> None:
        colors, says = self._colors, SAYS[state]
        path = QPainterPath()
        path.addRoundedRect(place, 7, 7)
        item = self.scene().addPath(
            path, QPen(QColor(colors.line)), QColor(colors.states[state])
        )
        item.setToolTip("\n".join(task.rpartition(".")[2] for task in box.tasks))
        count = f"{len(box.tasks)} task{'s' if len(box.tasks) != 1 else ''}"
        self._text(box.title, place.x() + 6, place.y() + 5, 9, colors.text)
        below = f"{says} · {count}" if says else count
        self._text(below, place.x() + 6, place.y() + 25, 8, colors.muted)

    def _text(
        self,
        text: str,
        x: float,
        y: float,
        size: int,
        color: str,
        bold: bool = False,
    ) -> None:
        font = QFont(self.font().family(), size)
        font.setBold(bold)
        item = self.scene().addText(text, font)
        item.setDefaultTextColor(QColor(color))
        item.setPos(x, y)
        item.setAcceptedMouseButtons(Qt.MouseButton.NoButton)

    def _arrow(self, start: QRectF, end: QRectF) -> None:
        a = QPointF(start.right(), start.center().y())
        b = QPointF(end.left(), end.center().y())
        bend = max(_GAP_X / 2, abs(b.x() - a.x()) / 3)
        path = QPainterPath(a)
        path.cubicTo(a + QPointF(bend, 0), b - QPointF(bend, 0), b)
        line = QColor(self._colors.line)
        self.scene().addPath(path, QPen(line, 1.5)).setZValue(-1)
        head = QPolygonF(
            [b, b + QPointF(-_ARROW, -_ARROW / 2), b + QPointF(-_ARROW, _ARROW / 2)]
        )
        self.scene().addPolygon(head, QPen(line), line)

    def _smallest(self) -> float:
        """The size that shows it all, which is at most the real one."""
        # Without the scroll bars, which are not there when it all shows.
        found, view = self.sceneRect(), self.maximumViewportSize()
        across, along = view.width() - _EDGE, view.height() - _EDGE
        return min(across / found.width(), along / found.height(), 1.0)

    def _fit(self) -> None:
        """Show it all, until the user zooms."""
        if self._zoomed:
            return
        found = self.scene().itemsBoundingRect().adjusted(-20, -20, 20, 20)
        self.scene().setSceneRect(found)
        self.resetTransform()
        scale = self._smallest()
        self.scale(scale, scale)
        self.centerOn(found.center())
        self._enable()

    def show_all(self) -> None:
        self._zoomed = False
        self._fit()

    def zoom(self, factor: float, under_mouse: bool = False) -> None:
        """Change the size, around the center or the place of the mouse."""
        now, smallest = self.transform().m11(), self._smallest()
        size = min(now * factor, _LARGEST)
        if size <= smallest:
            self.show_all()
            return
        self._zoomed = True
        anchor = QGraphicsView.ViewportAnchor
        self.setTransformationAnchor(
            anchor.AnchorUnderMouse if under_mouse else anchor.AnchorViewCenter
        )
        self.scale(size / now, size / now)
        self._enable()

    def move_by(self, right: int, down: int) -> None:
        """Move over the drawing, a part of what shows at a time."""
        for bar, way in (
            (self.horizontalScrollBar(), right),
            (self.verticalScrollBar(), down),
        ):
            bar.setValue(bar.value() + round(way * bar.pageStep() * _STEP))

    def _enable(self, *_) -> None:
        """Let the user press only the buttons that do something."""
        across, along = self.horizontalScrollBar(), self.verticalScrollBar()
        size = self.transform().m11()
        for name, enabled in (
            ("Move to the left", across.value() > across.minimum()),
            ("Move to the right", across.value() < across.maximum()),
            ("Move up", along.value() > along.minimum()),
            ("Move down", along.value() < along.maximum()),
            ("Zoom out", self._zoomed),
            ("Zoom in", size < _LARGEST),
            ("Show it all", self._zoomed),
        ):
            self.buttons[name].setEnabled(enabled)

    def resizeEvent(self, event) -> None:
        super().resizeEvent(event)
        self.bar.adjustSize()
        corner = self.viewport().geometry().bottomRight()
        self.bar.move(corner - self.bar.rect().bottomRight() - QPoint(10, 10))
        if not self.scene().items():
            return
        if self._zoomed and self.transform().m11() <= self._smallest():
            self._zoomed = False  # the window grew
        self._fit()

    def wheelEvent(self, event) -> None:
        turn = event.angleDelta().y()
        if turn:  # a touchpad also moves to the sides
            self.zoom(_ZOOM ** (turn / _TURN), under_mouse=True)

    def viewportEvent(self, event) -> bool:
        """Zoom with a pinch on a touchpad too."""
        if (
            isinstance(event, QNativeGestureEvent)
            and event.gestureType() is Qt.NativeGestureType.ZoomNativeGesture
        ):
            self.zoom(1 + event.value(), under_mouse=True)
            return True
        return super().viewportEvent(event)
