"""The databases of the project: their tables, and the rows of a query."""

from collections.abc import Sequence

from PySide6.QtCore import Qt, Signal
from PySide6.QtGui import QFontDatabase, QKeySequence, QPalette, QShortcut
from PySide6.QtWidgets import (
    QApplication,
    QComboBox,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QListWidget,
    QPlainTextEdit,
    QPushButton,
    QSplitter,
    QTableWidget,
    QTableWidgetItem,
    QTabWidget,
    QVBoxLayout,
    QWidget,
)

from debussy.application.browser import MOST_ROWS, Database, TextRows
from debussy.application.modeling.diagram import Diagram
from debussy.interface.gui.jobs import DrawSource, ListTables, ReadRows
from debussy.interface.gui.pages.model import DiagramPanel
from debussy.interface.gui.widgets import Problem, plain_text, small_text, title_label

_WAREHOUSE = "The warehouse of the project"
_WIDEST = 320
_NOT_A_SOURCE = (
    "The diagram shows the keys that a source declares: choose a connection.\n"
    "The one of a data vault or of a star schema is in its pipeline, in Model."
)


class RowsTable(QTableWidget):
    """The rows of a query. What is selected can be copied to a spreadsheet."""

    def __init__(self) -> None:
        super().__init__()
        self.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self.verticalHeader().setDefaultSectionSize(24)

    def show_rows(self, found: TextRows) -> None:
        self.clear()
        self.setColumnCount(len(found.columns))
        self.setRowCount(len(found.rows))
        self.setHorizontalHeaderLabels(found.columns)
        muted = self.palette().color(QPalette.ColorRole.PlaceholderText)
        for at, row in enumerate(found.rows):
            for column, value in enumerate(row):
                item = QTableWidgetItem("NULL" if value is None else value)
                if value is None:
                    item.setForeground(muted)
                self.setItem(at, column, item)
        self.resizeColumnsToContents()
        for column in range(self.columnCount()):
            self.setColumnWidth(column, min(self.columnWidth(column), _WIDEST))

    def keyPressEvent(self, event) -> None:
        if event.matches(QKeySequence.StandardKey.Copy):
            self.copy()
        else:
            super().keyPressEvent(event)

    def copy(self) -> None:
        """Put the selected cells in the clipboard, with tabs between them."""
        lines: dict[int, list[str]] = {}
        for index in sorted(self.selectedIndexes()):
            # A tab or a new line in a value would start another cell.
            text = " ".join(str(index.data()).split())
            lines.setdefault(index.row(), []).append(text)
        QApplication.clipboard().setText("\n".join(map("\t".join, lines.values())))


class BrowserPage(QWidget):
    """Chooses a database, lists its tables, and shows the first rows of a query."""

    #: The operation to do. The answer comes in ``show_tables``, ``show_rows`` or
    #: ``show_diagram``.
    asked = Signal(object)
    #: Stop the query.
    stopped = Signal()

    def __init__(self) -> None:
        super().__init__()
        self.databases = QComboBox()
        self.databases.activated.connect(self._changed)
        self.schema = QLineEdit(placeholderText="the default one")
        self.schema.setMaximumWidth(180)
        self.schema.returnPressed.connect(self.refresh)
        self._schema_label = QLabel("Schema")
        self.refresh_button = QPushButton("Show the tables")
        self.refresh_button.clicked.connect(self.refresh)
        header = QHBoxLayout()
        header.addWidget(QLabel("Database"))
        header.addWidget(self.databases)
        header.addWidget(self._schema_label)
        header.addWidget(self.schema)
        header.addWidget(self.refresh_button)
        header.addStretch()
        split = QSplitter()
        split.addWidget(self._tables_part())
        self.tabs = QTabWidget()
        self.tabs.addTab(self._query_part(), "Query")
        self.tabs.addTab(self._diagram_part(), "Diagram")
        self.tabs.currentChanged.connect(self._draw_once)
        split.addWidget(self.tabs)
        split.setStretchFactor(1, 1)
        split.setSizes([260, 680])
        layout = QVBoxLayout(self)
        layout.addWidget(title_label("Data", 4))
        layout.addWidget(
            plain_text(
                "See what is in your sources and in the warehouse. Nothing can be "
                "changed from here."
            )
        )
        layout.addLayout(header)
        layout.addWidget(split, stretch=1)
        self.set_busy(False)

    def _tables_part(self) -> QWidget:
        part = QWidget()
        column = QVBoxLayout(part)
        column.setContentsMargins(0, 0, 0, 0)
        self.filter = QLineEdit(placeholderText="Find a table")
        self.filter.setClearButtonEnabled(True)
        self.filter.textChanged.connect(self._filter)
        self.tables = QListWidget()
        self.tables.setToolTip("A click writes its query, and two clicks run it")
        self.tables.itemClicked.connect(lambda item: self.write_query(item.text()))
        self.tables.itemDoubleClicked.connect(lambda _: self.run())
        self.tables_note = small_text()
        self.tables_note.setWordWrap(True)
        for widget in (self.filter, self.tables, self.tables_note):
            column.addWidget(widget)
        return part

    def _query_part(self) -> QWidget:
        part = QSplitter(Qt.Orientation.Vertical)
        top = QWidget()
        column = QVBoxLayout(top)
        column.setContentsMargins(0, 0, 0, 0)
        self.sql = QPlainTextEdit(
            placeholderText="Choose a table, or write a query: SELECT ..."
        )
        self.sql.setFont(QFontDatabase.systemFont(QFontDatabase.SystemFont.FixedFont))
        column.addWidget(self.sql)
        self.run_button = QPushButton("Run the query")
        keys = QKeySequence("Ctrl+Return")
        shown = keys.toString(QKeySequence.SequenceFormat.NativeText)
        self.run_button.setToolTip(f"{shown} does it too")
        self.run_button.clicked.connect(self.run)
        QShortcut(keys, self, self.run)
        self.stop_button = QPushButton("Cancel")
        self.stop_button.clicked.connect(self.stopped)
        self.note = small_text()
        buttons = QHBoxLayout()
        buttons.addWidget(self.run_button)
        buttons.addWidget(self.stop_button)
        buttons.addWidget(self.note, stretch=1)
        column.addLayout(buttons)
        self.problem = Problem()
        column.addWidget(self.problem)
        self.rows = RowsTable()
        part.addWidget(top)
        part.addWidget(self.rows)
        part.setSizes([180, 420])
        return part

    def _diagram_part(self) -> QWidget:
        self.diagram = DiagramPanel()
        #: Whether the diagram is the one of the database that is chosen.
        self._is_drawn = False
        self.draw_button = QPushButton("Draw the tables")
        self.draw_button.setToolTip(
            "The ones in the list: write in “Find a table” to draw only some"
        )
        self.draw_button.clicked.connect(self.draw)
        self.diagram.header.addWidget(self.draw_button)
        return self.diagram

    def _draw_once(self, *_) -> None:
        """Draw the source when its diagram shows for the first time."""
        shows = self.tabs.currentWidget() is self.diagram
        if shows and not self._is_drawn and self.draw_button.isEnabled():
            self.draw()

    def draw(self) -> None:
        if not self.database.connection:
            self.diagram.show_text(_NOT_A_SOURCE)
            return
        self._is_drawn = True
        self.diagram.show_text("Reading the tables and their keys...")
        self.asked.emit(DrawSource(self.database, self.filter.text().strip()))

    def show_diagram(self, diagram: Diagram) -> None:
        self.diagram.show_diagram(
            diagram, "The database declares no foreign key between these tables"
        )

    def show_databases(self, connections: Sequence[str]) -> None:
        """Offer the warehouse and the ``connections``, and keep the chosen one."""
        names = [_WAREHOUSE, *connections]
        if names == [self.databases.itemText(n) for n in range(self.databases.count())]:
            return
        chosen = self.databases.currentText()
        self.databases.clear()
        self.databases.addItems(names)
        if chosen in names:
            self.databases.setCurrentText(chosen)
        else:
            self._changed()

    def reset(self) -> None:
        """Forget the databases of the project that was open."""
        self.databases.clear()
        self.sql.clear()
        self._clear()

    def _clear(self) -> None:
        self.tables.clear()
        self.rows.setRowCount(0)
        self.rows.setColumnCount(0)
        self._is_drawn = False
        self.diagram.show_text("")
        for label in (self.note, self.tables_note, self.problem):
            label.setText("")

    @property
    def database(self) -> Database:
        if self.databases.currentIndex() <= 0:
            return Database()
        return Database(self.databases.currentText(), self.schema.text().strip())

    def _changed(self, *_) -> None:
        """Another database was chosen."""
        self.schema.clear()
        for widget in (self.schema, self._schema_label):  # the warehouse lists them all
            widget.setVisible(bool(self.database.connection))
        self._clear()
        self.refresh()

    def refresh(self) -> None:
        self.problem.say("")
        self.tables_note.setText("Reading the tables...")
        self.asked.emit(ListTables(self.database))

    def show_tables(self, names: Sequence[str]) -> None:
        self.tables.clear()
        self.tables.addItems(names)
        self._filter()
        self._draw_once()

    def _filter(self, *_) -> None:
        wanted, shown = self.filter.text().strip().lower(), 0
        for row in range(self.tables.count()):
            item = self.tables.item(row)
            hidden = wanted not in item.text().lower()
            item.setHidden(hidden)
            shown += not hidden
        count = self.tables.count()
        if not count:
            text = "No table here"
            if not self.database.connection:
                text += " yet: run a pipeline that loads the warehouse"
        else:
            text = f"{shown} of {count} tables" if wanted else f"{count} tables"
        self.tables_note.setText(text)

    def write_query(self, table: str) -> None:
        """Write the query of the rows of ``table``. An undo brings the last one back."""
        cursor = self.sql.textCursor()
        cursor.select(cursor.SelectionType.Document)
        cursor.insertText(f"SELECT *\nFROM {table}")

    def run(self) -> None:
        if not self.run_button.isEnabled():
            return
        self.problem.say("")
        self.note.setText("Running...")
        self.rows.setRowCount(0)
        self.asked.emit(ReadRows(self.database, self.sql.toPlainText()))

    def show_rows(self, found: TextRows) -> None:
        self.rows.show_rows(found)
        count = len(found.rows)
        self.note.setText(
            f"The first {MOST_ROWS} rows: there are more"
            if found.more
            else f"{count} row{'s' * (count != 1)}"
        )

    def show_problem(self, text: str) -> None:
        """Why the tables or the rows could not be read."""
        for label in (self.note, self.tables_note):
            if label.text().endswith("..."):
                label.setText("")
        self.problem.say(text)
        if self.tabs.currentWidget() is self.diagram:
            self._is_drawn = False
            self.diagram.show_text(text)

    def set_busy(self, busy: bool) -> None:
        for widget in (self.databases, self.schema, self.refresh_button, self.tables):
            widget.setEnabled(not busy)
        self.draw_button.setEnabled(not busy)
        self.run_button.setEnabled(not busy)
        self.stop_button.setEnabled(busy)
