"""The tables of a database, and the ones of the warehouse in their layers."""

from collections.abc import Sequence

from PySide6.QtCore import Qt, Signal
from PySide6.QtWidgets import QTreeWidget, QTreeWidgetItem

from debussy.application.browser import TableName

_SQL = Qt.ItemDataRole.UserRole


class TableTree(QTreeWidget):
    """Lists the tables, in the group that each one has."""

    #: A table was clicked, by the name that a query gives it.
    chosen = Signal(str)
    #: A table was clicked twice.
    opened = Signal()

    def __init__(self) -> None:
        super().__init__()
        self.tables: list[QTreeWidgetItem] = []
        self.groups: dict[str, QTreeWidgetItem] = {}
        self.setHeaderHidden(True)
        self.itemClicked.connect(self._click)
        self.itemDoubleClicked.connect(self._open)

    def _click(self, item: QTreeWidgetItem) -> None:
        if sql := item.data(0, _SQL):
            self.chosen.emit(sql)

    def _open(self, item: QTreeWidgetItem) -> None:
        if item.data(0, _SQL):
            self.opened.emit()

    def show_tables(self, tables: Sequence[TableName]) -> None:
        self.clear()
        self.tables, self.groups = [], {}
        for table in tables:
            # With no group, the name alone may not say which table it is.
            item = QTreeWidgetItem([table.name if table.group else table.sql])
            item.setData(0, _SQL, table.sql)
            item.setToolTip(0, table.sql)
            self.tables.append(item)
            if not table.group:
                self.addTopLevelItem(item)
                continue
            if table.group not in self.groups:
                self.groups[table.group] = group = QTreeWidgetItem([table.group])
                group.setFlags(Qt.ItemFlag.ItemIsEnabled)
                font = self.font()
                font.setBold(True)
                group.setFont(0, font)
                self.addTopLevelItem(group)
            self.groups[table.group].addChild(item)
        self.setRootIsDecorated(bool(self.groups))
        self.expandAll()

    def filter(self, text: str) -> int:
        """Show the tables that have ``text``, and say how many they are."""
        for item in self.tables:
            item.setHidden(text.lower() not in item.data(0, _SQL).lower())
        shown = [item for item in self.tables if not item.isHidden()]
        parents = [item.parent() for item in shown]
        for group in self.groups.values():
            group.setHidden(group not in parents)
        return len(shown)
