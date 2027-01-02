"""A drawing that the user zooms and moves over."""

from dataclasses import dataclass

from PySide6.QtCore import QEvent, QPoint, Qt
from PySide6.QtGui import QColor, QFont, QNativeGestureEvent, QPainter
from PySide6.QtWidgets import (
    QFrame,
    QGraphicsScene,
    QGraphicsView,
    QHBoxLayout,
    QToolButton,
)

from debussy.interface.gui.theme import is_dark

#: What a button or a turn of the wheel does to the size, and the largest size.
_ZOOM, _LARGEST = 1.15, 3.0
#: What Qt says of one turn of the wheel. A touchpad says less, many times.
_TURN = 120
#: The part of the drawing that a button moves by.
_STEP = 0.25
#: What is left free around the drawing, so that no scroll bar shows.
_EDGE = 4


@dataclass(frozen=True)
class Colors:
    background: str
    #: What is over the background, such as a lane or a table.
    panel: str
    #: What is behind a group of tables.
    area: str
    border: str
    line: str
    text: str
    muted: str


_LIGHT = Colors(
    "#f7f8fa", "#ffffff", "#eef1f5", "#dde2e8", "#9aa5b1", "#1d2733", "#5c6b7a"
)
_DARK = Colors(
    "#1b1d21", "#25282d", "#202328", "#3d434b", "#7d8894", "#e6e8eb", "#b4bcc5"
)


class View(QGraphicsView):
    """A drawing, or a message in its place.

    The wheel, a pinch and the buttons zoom, and a drag and the buttons move. The drawing
    is never smaller than what shows it all, nor out of sight.
    """

    # Here, since Qt calls ``changeEvent`` while it makes the widget.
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

    @property
    def is_dark(self) -> bool:
        return is_dark(self.palette())

    @property
    def colors(self) -> Colors:
        return _DARK if self.is_dark else _LIGHT

    def draw_again(self) -> None:
        """Draw the same with the colors of the theme, unless nothing was drawn."""

    def changeEvent(self, event) -> None:
        """Draw it again when the theme changes."""
        super().changeEvent(event)
        if event.type() is not QEvent.Type.PaletteChange:
            return
        if self._message:
            self.show_text(self._message)
        else:
            self.draw_again()

    def show_text(self, text: str) -> None:
        """A message in place of the drawing."""
        self._message = text
        self._zoomed = False
        self.bar.hide()
        self._clear()
        self.add_text(text, 0, 0, 11, self.colors.muted)
        self.fit()

    def start(self, is_new: bool) -> None:
        """Begin a drawing, in place of what shows. A new one shows whole."""
        if is_new:
            self._zoomed = False
        self._message = ""
        self.bar.show()
        self._clear()

    def _clear(self) -> None:
        self.setBackgroundBrush(QColor(self.colors.background))
        self.scene().clear()

    def add_text(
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

    def _smallest(self) -> float:
        """The size that shows it all, which is at most the real one."""
        # Without the scroll bars, which are not there when it all shows.
        found, view = self.sceneRect(), self.maximumViewportSize()
        across, along = view.width() - _EDGE, view.height() - _EDGE
        return min(across / found.width(), along / found.height(), 1.0)

    def fit(self) -> None:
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
        self.fit()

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
        self.fit()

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
