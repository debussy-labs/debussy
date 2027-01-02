"""The columns of a table of a model, as tables that the user fills."""

import re
from collections.abc import Mapping, Sequence

from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QComboBox,
    QHBoxLayout,
    QHeaderView,
    QPushButton,
    QSizePolicy,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from debussy.application.errors import ApplicationError

_ROW = 26
#: The rows to write the columns of a source that the project does not know.
_FREE_ROWS = 3
_MOST_ROWS = 12
_COLUMN = re.compile(r"(\w+)\.([^\s.,()]+)")


def _stretch(table: QTableWidget) -> None:
    table.verticalHeader().hide()
    table.verticalHeader().setDefaultSectionSize(_ROW)
    header = table.horizontalHeader()
    header.setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
    # As wide as the form, and not the other way around.
    table.setSizePolicy(QSizePolicy.Policy.Ignored, QSizePolicy.Policy.Preferred)
    rows = min(max(table.rowCount(), 3), _MOST_ROWS)
    table.setMinimumHeight(rows * _ROW + header.sizeHint().height() + 4)


def _text(table: QTableWidget, row: int, column: int) -> str:
    item = table.item(row, column)
    return item.text().strip() if item else ""


def _check_names(names: Sequence[str]) -> None:
    """Refuse what a mapping of names would lose without a word."""
    if "" in names:
        raise ApplicationError("Give each column a name")
    if twice := sorted({name for name in names if names.count(name) > 1}):
        raise ApplicationError(f"Two columns have the name {', '.join(twice)}")


class SourceColumns(QTableWidget):
    """Chooses columns of a source, their new names, and the codes that they have."""

    def __init__(
        self,
        known: Sequence[str],
        columns: Sequence[str] | Mapping[str, str],
        references: Mapping[str, str],
        codes: Sequence[str],
    ) -> None:
        super().__init__()
        named = columns if isinstance(columns, Mapping) else {c: c for c in columns}
        #: The new name of each column that the model has -> the column.
        rows = list(named.items())
        rows += [("", name) for name in known if name not in named.values()]
        rows += [("", "")] * (0 if known else _FREE_ROWS)
        titles = ["Column", "New name", *(["Is a code of"] if codes else [])]
        self.setColumnCount(len(titles))
        self.setHorizontalHeaderLabels(titles)
        self.setRowCount(len(rows))
        for row, (new, name) in enumerate(rows):
            item = QTableWidgetItem(name)
            flags = item.flags() | Qt.ItemFlag.ItemIsUserCheckable
            item.setFlags(flags if not known else flags & ~Qt.ItemFlag.ItemIsEditable)
            state = Qt.CheckState.Checked if new else Qt.CheckState.Unchecked
            item.setCheckState(state)
            self.setItem(row, 0, item)
            self.setItem(row, 1, QTableWidgetItem("" if new == name else new))
            if codes:
                editor = QComboBox()
                editor.addItems(["", *codes])
                editor.setCurrentText(references.get(new, ""))
                self.setCellWidget(row, 2, editor)
        _stretch(self)

    def _rows(self) -> list[tuple[str, str, str]]:
        """The new name, the column and the code of each one that is checked."""
        found = []
        for row in range(self.rowCount()):
            item = self.item(row, 0)
            name = _text(self, row, 0)
            if not item or item.checkState() is not Qt.CheckState.Checked or not name:
                continue
            editor = self.cellWidget(row, 2)
            code = editor.currentText() if isinstance(editor, QComboBox) else ""
            found.append((_text(self, row, 1) or name, name, code))
        return found

    def columns(self) -> list[str] | dict[str, str]:
        rows = self._rows()
        _check_names([name for name, _, _ in rows])
        if all(new == old for new, old, _ in rows):
            return [old for _, old, _ in rows]
        return {new: old for new, old, _ in rows}

    def references(self) -> dict[str, str]:
        return {new: code for new, _, code in self._rows() if code}


class ModelColumns(QWidget):
    """The columns of a dimension or of a fact: a name, and where it comes from."""

    def __init__(
        self,
        columns: Sequence[str] | Mapping[str, object] | None,
        tables: Mapping[str, Sequence[str]],
    ) -> None:
        super().__init__()
        self._tables = tables
        #: The columns that were a list stay one, while no name changes.
        self._was_list = not isinstance(columns, Mapping)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        self.table = QTableWidget(0, 2)
        self.table.setHorizontalHeaderLabels(["Name", "Comes from"])
        layout.addWidget(self.table)
        buttons = QHBoxLayout()
        for text, slot in (
            ("Add a column", self.add),
            ("Remove the column", self.remove),
        ):
            button = QPushButton(text)
            button.clicked.connect(lambda _=False, slot=slot: slot())
            buttons.addWidget(button)
        buttons.addStretch()
        layout.addLayout(buttons)
        if isinstance(columns, Mapping):
            for name, value in columns.items():
                self.add(name, _shown(value))
        else:
            for value in columns or ():
                self.add(value.partition(".")[2], value)
        _stretch(self.table)

    def add(self, name: str = "", value: str = "") -> None:
        row = self.table.rowCount()
        self.table.insertRow(row)
        self.table.setItem(row, 0, QTableWidgetItem(name))
        editor = QComboBox(editable=True)
        editor.addItems(
            [f"{t}.{c}" for t, names in self._tables.items() for c in names]
        )
        editor.setCurrentText(value)
        editor.setToolTip(
            "A column, as table.column. Several, with a comma between them, give the "
            "first that is not null. Anything else is SQL"
        )
        editor.textActivated.connect(lambda _, editor=editor: self._name(editor))
        self.table.setCellWidget(row, 1, editor)

    def _name(self, editor: QComboBox) -> None:
        """Name a new column as the one that was chosen for it."""
        for row in range(self.table.rowCount()):
            if self.table.cellWidget(row, 1) is editor and not _text(
                self.table, row, 0
            ):
                name = editor.currentText().partition(".")[2]
                self.table.setItem(row, 0, QTableWidgetItem(name))

    def remove(self) -> None:
        rows = {index.row() for index in self.table.selectedIndexes()}
        for row in sorted(rows or {self.table.currentRow()}, reverse=True):
            self.table.removeRow(row)

    def _value(self, text: str) -> object:
        parts = [part.strip() for part in text.split(",")]
        found = [_COLUMN.fullmatch(part) for part in parts]
        if not all(match and match[1] in self._tables for match in found):
            return {"sql": text}
        return parts[0] if len(parts) == 1 else parts

    def columns(self) -> list[str] | dict[str, object]:
        rows = []
        for row in range(self.table.rowCount()):
            editor = self.table.cellWidget(row, 1)
            text = editor.currentText().strip() if isinstance(editor, QComboBox) else ""
            name = _text(self.table, row, 0)
            if name or text:
                rows.append((name, self._value(text)))
        _check_names([name for name, _ in rows])
        if self._was_list and all(
            isinstance(value, str) and value.partition(".")[2] == name
            for name, value in rows
        ):
            return [str(value) for _, value in rows]
        return dict(rows)


def _shown(value) -> str:
    if isinstance(value, Mapping):
        return str(value.get("sql", ""))
    return value if isinstance(value, str) else ", ".join(value)
