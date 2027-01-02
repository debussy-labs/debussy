"""The drawing of a model: its tables, and the lines between their columns."""

from collections.abc import Mapping

from PySide6.QtCore import QPoint, QPointF, QRectF, QSizeF, Qt, Signal
from PySide6.QtGui import QColor, QFont, QFontMetricsF, QPainter, QPainterPath, QPen
from PySide6.QtWidgets import QGraphicsItem, QGraphicsPathItem

from debussy.application.modeling.diagram import Diagram, DiagramTable, Relation, Role
from debussy.interface.gui.drawing.layout import place
from debussy.interface.gui.drawing.view import View

_HEADER, _ROW, _PAD, _ROUND = 40, 19, 9, 6
_LEAST_WIDTH, _MOST_WIDTH = 150, 320
#: The room for PK or FK, before the name of a column.
_MARK = 24
_FOOT = 7
#: The dot that a new line begins at, and how near to it a click is on it.
_DOT, _NEAR = 5, 11
#: The room in an area, around its tables and for its title.
_EDGE, _TITLE = 18, 20
#: Role -> the color of its tables, with light colors and with dark ones.
_LIGHT = {
    Role.TABLE: "#dfe5ec",
    Role.HUB: "#bcd7fb",
    Role.LINK: "#f9d0b4",
    Role.SATELLITE: "#fbe7a8",
    Role.REFERENCE: "#dcdfe4",
    Role.DIMENSION: "#c5e8cd",
    Role.FACT: "#dccdf6",
}
_DARK = {
    Role.TABLE: "#3c4653",
    Role.HUB: "#234a7d",
    Role.LINK: "#7a4423",
    Role.SATELLITE: "#665417",
    Role.REFERENCE: "#4a5058",
    Role.DIMENSION: "#26573a",
    Role.FACT: "#523a80",
}


class _Table(QGraphicsItem):
    """A table, which the user can move."""

    def __init__(self, view: "Tables", table: DiagramTable) -> None:
        super().__init__()
        self._view = view
        self.table = table
        self._names = {
            relation.column.lower()
            for relation in view.diagram.relations
            if relation.start == table.name
        }
        self.columns = [
            column
            for column in table.columns
            if not view.only_keys or column.is_key or column.name.lower() in self._names
        ]
        self._small = QFont(view.font().family(), 8)
        self._normal = QFont(view.font().family(), 9)
        self._title = QFont(view.font().family(), 10)
        self._title.setBold(True)
        self.width = self._width()
        self.setFlag(QGraphicsItem.GraphicsItemFlag.ItemIsMovable)
        self.setFlag(QGraphicsItem.GraphicsItemFlag.ItemIsSelectable)
        self.setFlag(QGraphicsItem.GraphicsItemFlag.ItemSendsGeometryChanges)
        self.setToolTip(f"{table.role}: {table.name}")

    def _width(self) -> float:
        normal, small = QFontMetricsF(self._normal), QFontMetricsF(self._small)
        title = QFontMetricsF(self._title).horizontalAdvance(self.table.name)
        widest = max(
            (
                _MARK
                + normal.horizontalAdvance(column.name)
                + (small.horizontalAdvance(column.type) + 14 if column.type else 0)
                for column in self.columns
            ),
            default=0.0,
        )
        if self._view.can_relate:
            title += 2 * _DOT + 6
        width = max(title, widest) + 2 * _PAD + 2
        return min(max(width, _LEAST_WIDTH), _MOST_WIDTH)

    @property
    def height(self) -> float:
        rows = len(self.columns) * _ROW
        return _HEADER + (rows + 8 if rows else 0)

    def boundingRect(self) -> QRectF:
        return QRectF(-2, -2, self.width + 4, self.height + 4)

    def side(self, column: str, right: bool) -> QPointF:
        """Where a line to ``column`` touches the table, on one of its sides."""
        names = [found.name.lower() for found in self.columns]
        y = _HEADER / 2
        if column.lower() in names:
            y = _HEADER + 4 + (names.index(column.lower()) + 0.5) * _ROW
        return self.pos() + QPointF(self.width if right else 0, y)

    @property
    def dot(self) -> QPointF:
        return QPointF(self.width - _PAD - _DOT, _HEADER / 2)

    @property
    def first_key(self) -> str:
        return next((column.name for column in self.columns if column.is_key), "")

    def paint(self, painter: QPainter, option, widget=None) -> None:
        colors = self._view.colors
        whole = QRectF(0, 0, self.width, self.height)
        path = QPainterPath()
        path.addRoundedRect(whole, _ROUND, _ROUND)
        painter.fillPath(path, QColor(colors.panel))
        painter.save()
        painter.setClipPath(path)
        painter.fillRect(
            QRectF(0, 0, self.width, _HEADER), self._view.color_of(self.table.role)
        )
        painter.restore()
        line = QPen(QColor(colors.line), 1)
        if self.isSelected():
            line = QPen(self._view.palette().highlight().color(), 2)
        painter.setPen(line)
        painter.drawPath(path)
        inside = self.width - 2 * _PAD
        if self._view.can_relate:
            painter.setBrush(QColor(colors.panel))
            painter.drawEllipse(self.dot, _DOT, _DOT)
            painter.setBrush(Qt.BrushStyle.NoBrush)
            inside -= 2 * _DOT + 4
        self._write(painter, self._title, colors.text, (_PAD, 4, inside, 18))
        painter.setFont(self._small)
        painter.setPen(QColor(colors.muted))
        painter.drawText(QRectF(_PAD, 21, inside, 15), 0, self.table.role)
        inside = self.width - 2 * _PAD
        for at, column in enumerate(self.columns):
            self._paint_column(painter, column, _HEADER + 4 + at * _ROW, inside)

    def _paint_column(self, painter, column, top: float, inside: float) -> None:
        colors = self._view.colors
        middle = Qt.AlignmentFlag.AlignVCenter
        mark = "PK" if column.is_key else ""
        if column.name.lower() in self._names:
            mark = "FK"
        painter.setFont(self._small)
        painter.setPen(QColor(colors.muted))
        painter.drawText(QRectF(_PAD, top, _MARK, _ROW), middle, mark)
        painter.drawText(
            QRectF(_PAD, top, inside, _ROW),
            middle | Qt.AlignmentFlag.AlignRight,
            column.type,
        )
        room = inside - _MARK
        if column.type:
            room -= QFontMetricsF(self._small).horizontalAdvance(column.type) + 10
        painter.setFont(self._normal)
        painter.setPen(QColor(colors.text))
        name = QFontMetricsF(self._normal).elidedText(
            column.name, Qt.TextElideMode.ElideRight, room
        )
        painter.drawText(QRectF(_PAD + _MARK, top, room + 2, _ROW), middle, name)

    def _write(self, painter: QPainter, font: QFont, color: str, where: tuple) -> None:
        painter.setFont(font)
        painter.setPen(QColor(color))
        text = QFontMetricsF(font).elidedText(
            self.table.name, Qt.TextElideMode.ElideMiddle, where[2]
        )
        painter.drawText(QRectF(*where), Qt.AlignmentFlag.AlignVCenter, text)

    def itemChange(self, change, value):
        if change is QGraphicsItem.GraphicsItemChange.ItemPositionHasChanged:
            self._view.moved(self)
        return super().itemChange(change, value)


class _Line(QGraphicsPathItem):
    """A line from the column that names a table to the key of that table.

    Its end with three lines is the one of the many rows.
    """

    def __init__(self, view: "Tables", relation: Relation) -> None:
        super().__init__()
        self._view = view
        self.relation = relation
        self.setZValue(-1)
        self.setToolTip(
            f"{relation.start}.{relation.column} names a row of {relation.end}"
        )
        self.update_path()
        self.paint_color()

    def paint_color(self) -> None:
        """Mark the lines of the table that is chosen."""
        chosen = self._view.chosen
        if chosen in (self.relation.start, self.relation.end):
            self.setPen(QPen(self._view.palette().highlight().color(), 2))
        else:
            self.setPen(QPen(QColor(self._view.colors.line), 1.4))

    def update_path(self) -> None:
        start = self._view.items_by_name[self.relation.start]
        end = self._view.items_by_name[self.relation.end]
        # From the side that looks at the other table, or around one that is above it.
        to_right = end.pos().x() >= start.pos().x() + start.width
        to_left = end.pos().x() + end.width <= start.pos().x()
        a = start.side(self.relation.column, right=not to_left)
        b = end.side(end.first_key, right=not to_right)
        out = 1 if not to_left else -1
        back = -1 if to_right else 1
        bend = max(34.0, abs(b.x() - a.x()) / 2.5) if to_right or to_left else 40.0
        path = QPainterPath(a + QPointF(out * _FOOT, 0))
        path.cubicTo(a + QPointF(out * bend, 0), b + QPointF(back * bend, 0), b)
        for way in (-1, 0, 1):
            path.moveTo(a + QPointF(out * _FOOT, 0))
            path.lineTo(a + QPointF(0, way * _FOOT * 0.7))
        path.moveTo(b + QPointF(back * _FOOT, -_FOOT * 0.6))
        path.lineTo(b + QPointF(back * _FOOT, _FOOT * 0.6))
        self.setPath(path)


class _Area(QGraphicsItem):
    """What is behind the tables of a group, with its name."""

    def __init__(self, view: "Tables", group: str) -> None:
        super().__init__()
        self._view = view
        self.title = group
        self._font = QFont(view.font().family(), 11)
        self._font.setBold(True)
        self._room = QRectF()
        self.setZValue(-2)
        self.setAcceptedMouseButtons(Qt.MouseButton.NoButton)
        self.update_room()

    def update_room(self) -> None:
        """Go around the tables, where the user has them."""
        room = QRectF()
        for item in self._view.items_by_name.values():
            if item.table.group == self.title:
                room |= QRectF(item.pos(), QSizeF(item.width, item.height))
        least = QFontMetricsF(self._font).horizontalAdvance(self.title)
        room.setWidth(max(room.width(), least + 4))
        self.prepareGeometryChange()
        self._room = room.adjusted(-_EDGE, -_EDGE - _TITLE, _EDGE, _EDGE)

    def boundingRect(self) -> QRectF:
        return self._room.adjusted(-1, -1, 1, 1)

    def paint(self, painter: QPainter, option, widget=None) -> None:
        colors = self._view.colors
        painter.setPen(QPen(QColor(colors.border), 1.4))
        painter.setBrush(QColor(colors.area))
        painter.drawRoundedRect(self._room, _ROUND, _ROUND)
        painter.setFont(self._font)
        painter.setPen(QColor(colors.muted))
        line = self._room.adjusted(_EDGE, 8, -_EDGE, 0)
        painter.drawText(line, 0, self.title)


class Tables(View):
    """Draws a ``Diagram``, whose tables can be moved."""

    #: The name of the table that the user chose, or nothing.
    selected = Signal(str)
    #: The user drew a line from a table to another one.
    related = Signal(str, str)

    # Here, since Qt calls ``draw_again`` while it makes the widget.
    diagram = Diagram(())
    only_keys = False
    #: Whether the user can draw lines, from the dot of a table.
    can_relate = False

    def __init__(self) -> None:
        super().__init__()
        self.items_by_name: dict[str, _Table] = {}
        self._lines: list[_Line] = []
        self.areas: list[_Area] = []
        self.chosen = ""
        #: Whether the user moved a table, which then stays there.
        self.is_arranged = False
        #: Where the tables were drawn.
        self._drawn: dict[str, QPointF] = {}
        self._from: _Table | None = None
        self._new_line: QGraphicsPathItem | None = None
        self.scene().selectionChanged.connect(self._selection)

    def color_of(self, role: Role) -> QColor:
        return QColor((_DARK if self.is_dark else _LIGHT)[role])

    def draw_again(self) -> None:
        if self.diagram.tables:
            self.draw(self.diagram, self.places())

    def places(self) -> dict[str, QPointF]:
        return {name: item.pos() for name, item in self.items_by_name.items()}

    def show_columns(self, only_keys: bool) -> None:
        """Show all the columns, or only the ones of the keys."""
        self.only_keys = only_keys
        if self.diagram.tables:
            self.draw(self.diagram)

    def draw(
        self, diagram: Diagram, places: Mapping[str, QPointF] | None = None
    ) -> None:
        """Draw ``diagram``, with the tables in the ``places`` that they had."""
        chosen = self.chosen
        self.is_arranged = self.is_arranged and places is not None
        self.items_by_name, self._lines, self.areas = {}, [], []
        self.diagram = diagram
        self.start(is_new=places is None)
        for table in diagram.tables:
            item = self.items_by_name[table.name] = _Table(self, table)
            self.scene().addItem(item)
        sizes = {name: (i.width, i.height) for name, i in self.items_by_name.items()}
        found = place(diagram, sizes)
        for name, item in self.items_by_name.items():
            item.setPos((places or {}).get(name, QPointF(*found[name])))
        for relation in diagram.relations:
            line = _Line(self, relation)
            self._lines.append(line)
            self.scene().addItem(line)
        for group in dict.fromkeys(table.group for table in diagram.tables):
            if group:
                area = _Area(self, group)
                self.areas.append(area)
                self.scene().addItem(area)
        self._drawn = self.places()
        self.choose(chosen)
        self.fit()

    def choose(self, name: str) -> None:
        """Mark the table ``name``, if it is there."""
        for item in self.items_by_name.values():
            item.setSelected(item.table.name == name)

    def _selection(self) -> None:
        found = [i.table.name for i in self.items_by_name.values() if i.isSelected()]
        chosen = found[0] if found else ""
        if chosen == self.chosen:
            return
        self.chosen = chosen
        for line in self._lines:
            line.paint_color()
        self.selected.emit(chosen)

    def moved(self, item: _Table) -> None:
        for line in self._lines:
            if item.table.name in (line.relation.start, line.relation.end):
                line.update_path()
        for area in self.areas:
            if area.title == item.table.group:
                area.update_room()

    # -- a new line -------------------------------------------------------
    def _table_at(self, place: QPoint) -> _Table | None:
        return next((i for i in self.items(place) if isinstance(i, _Table)), None)

    def mousePressEvent(self, event) -> None:
        place = event.position().toPoint()
        table = self._table_at(place) if self.can_relate else None
        if table and event.button() is Qt.MouseButton.LeftButton:
            away = table.mapFromScene(self.mapToScene(place)) - table.dot
            if away.manhattanLength() <= _NEAR:
                self._from = table
                color = self.palette().highlight().color()
                self._new_line = self.scene().addPath(QPainterPath(), QPen(color, 2))
                return
        super().mousePressEvent(event)

    def mouseMoveEvent(self, event) -> None:
        if self._from is None or self._new_line is None:
            super().mouseMoveEvent(event)
            return
        path = QPainterPath(self._from.pos() + self._from.dot)
        path.lineTo(self.mapToScene(event.position().toPoint()))
        self._new_line.setPath(path)

    def mouseReleaseEvent(self, event) -> None:
        start, self._from = self._from, None
        if start is None:
            super().mouseReleaseEvent(event)
            self.is_arranged = self.is_arranged or self.places() != self._drawn
            return
        if self._new_line is not None:
            self.scene().removeItem(self._new_line)
            self._new_line = None
        end = self._table_at(event.position().toPoint())
        if end is not None and end is not start:
            self.related.emit(start.table.name, end.table.name)
