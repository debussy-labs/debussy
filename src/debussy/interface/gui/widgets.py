"""The fields of the forms, as widgets."""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from PySide6.QtCore import QEvent, Qt
from PySide6.QtGui import QPalette
from PySide6.QtWidgets import (
    QComboBox,
    QFileDialog,
    QFormLayout,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QListWidget,
    QListWidgetItem,
    QPlainTextEdit,
    QPushButton,
    QScrollArea,
    QVBoxLayout,
    QWidget,
)

from debussy.interface.gui.forms import Field, Form, Kind
from debussy.interface.gui.theme import is_dark

_LIST_HEIGHT = 90
_LINE_LENGTH = 60

Editor = QLineEdit | QPlainTextEdit | QListWidget | QComboBox


@dataclass(frozen=True)
class Choices:
    """What the project and the session have to choose from."""

    #: Each pipeline -> its type.
    pipelines: Mapping[str, str] = field(default_factory=dict)
    connections: Callable[[], Sequence[str]] = tuple
    #: Opens the window of the connections, on the one with this name.
    set_connection: Callable[[str], None] = lambda name: None


class Problem(QLabel):
    """Why the window cannot go on, in words and in red."""

    def __init__(self) -> None:
        super().__init__()
        self.setWordWrap(True)
        self.setTextFormat(Qt.TextFormat.PlainText)
        self.hide()

    def say(self, text: str) -> None:
        red = "#ff9a92" if is_dark(self.palette()) else "#b3261e"
        self.setStyleSheet(f"color: {red}")
        self.setText(text)
        self.setVisible(bool(text))


def wrapped(text: str) -> QLabel:
    """A paragraph over the fields of a window."""
    label = QLabel(text)
    label.setWordWrap(True)
    label.setTextFormat(Qt.TextFormat.PlainText)
    return label


def small_text(text: str = "") -> QLabel:
    """A help below a field, in the muted color of the system."""
    label = QLabel(text)
    # Qt keeps room for more lines under a text that may wrap.
    label.setWordWrap(len(text) > _LINE_LENGTH)
    label.setAlignment(Qt.AlignmentFlag.AlignTop)
    label.setTextFormat(Qt.TextFormat.PlainText)
    label.setForegroundRole(QPalette.ColorRole.PlaceholderText)
    return label


def plain_text(text: str) -> QLabel:
    label = QLabel(text)
    label.setWordWrap(True)
    label.setTextFormat(Qt.TextFormat.PlainText)
    return label


def title_label(text: str, larger: int) -> QLabel:
    label = QLabel(text)
    font = label.font()
    font.setPointSize(font.pointSize() + larger)
    font.setBold(True)
    label.setFont(font)
    return label


class Link(QLabel):
    """A link that changes its color with the theme, which a label does not do."""

    def __init__(self, address: str, text: str) -> None:
        super().__init__(f'<a href="{address}">{text}</a>')
        self.setOpenExternalLinks(True)

    def changeEvent(self, event) -> None:
        super().changeEvent(event)
        if event.type() is QEvent.Type.PaletteChange:
            text = self.text()
            self.clear()
            self.setText(text)


def scrolled(page: QWidget) -> QScrollArea:
    area = QScrollArea(widgetResizable=True)
    area.setFrameShape(QScrollArea.Shape.NoFrame)
    area.setWidget(page)
    return area


def check_list(names: Sequence[str], checked: bool) -> QListWidget:
    """A list whose items have a box to check."""
    widget = QListWidget()
    for name in names:
        item = QListWidgetItem(name, widget)
        item.setFlags(item.flags() | Qt.ItemFlag.ItemIsUserCheckable)
        item.setCheckState(
            Qt.CheckState.Checked if checked else Qt.CheckState.Unchecked
        )
    return widget


def checked_names(widget: QListWidget) -> list[str]:
    items = (widget.item(row) for row in range(widget.count()))
    return [item.text() for item in items if item.checkState() is Qt.CheckState.Checked]


class FieldWidget(QWidget):
    """One field: ``value`` is its text, or the names checked in its list."""

    def __init__(self, field: Field, choices: Choices) -> None:
        super().__init__()
        self.field = field
        self._choices = choices
        row = QHBoxLayout(self)
        row.setContentsMargins(0, 0, 0, 0)
        self.editor: Editor = self._editor()
        row.addWidget(self.editor, stretch=1)
        if field.kind is Kind.CONNECTION:
            self._button(row, "Set...", self._set_connection)
        elif field.kind is Kind.FOLDER:
            self._button(row, "Browse...", self._browse)

    def _editor(self) -> Editor:
        field, kind = self.field, self.field.kind
        if kind is Kind.SQL:
            editor = QPlainTextEdit(placeholderText=field.hint)
            editor.setMinimumHeight(_LIST_HEIGHT)
            return editor
        if kind is Kind.PIPELINES:
            editor = check_list(self._pipelines(), checked=False)
            editor.setMaximumHeight(_LIST_HEIGHT)
            return editor
        if kind in (Kind.CHOICE, Kind.PIPELINE, Kind.CONNECTION):
            editor = QComboBox()
            if kind is Kind.CONNECTION:
                editor.setEditable(True)
                editor.setLineEdit(QLineEdit(placeholderText=field.hint or "its name"))
                editor.addItems(list(self._choices.connections()))
                editor.setCurrentText("")
                return editor
            names = self._pipelines() if kind is Kind.PIPELINE else field.choices
            editor.addItems(["", *names])
            return editor
        return QLineEdit(placeholderText=field.hint)

    def _pipelines(self) -> list[str]:
        found = self._choices.pipelines.items()
        return [name for name, kind in found if kind in self.field.choices]

    @staticmethod
    def _button(row: QHBoxLayout, text: str, slot: Callable[[], None]) -> None:
        button = QPushButton(text)
        button.setAutoDefault(False)
        button.clicked.connect(slot)
        row.addWidget(button)

    def _set_connection(self) -> None:
        name = str(self.value).strip()
        self._choices.set_connection(name)
        if isinstance(self.editor, QComboBox):
            self.editor.clear()
            self.editor.addItems(list(self._choices.connections()))
            self.editor.setCurrentText(name)

    def _browse(self) -> None:
        folder = QFileDialog.getExistingDirectory(self, self.field.label)
        if folder:
            self.value = str(Path(folder))

    @property
    def value(self) -> str | tuple[str, ...]:
        editor = self.editor
        if isinstance(editor, QPlainTextEdit):
            return editor.toPlainText()
        if isinstance(editor, QListWidget):
            return tuple(checked_names(editor))
        if isinstance(editor, QComboBox):
            return editor.currentText()
        return editor.text()

    @value.setter
    def value(self, value: str | tuple[str, ...]) -> None:
        editor = self.editor
        if isinstance(editor, QPlainTextEdit):
            editor.setPlainText(str(value))
        elif isinstance(editor, QListWidget):
            for row in range(editor.count()):
                item = editor.item(row)
                state = Qt.CheckState.Checked
                if item.text() not in value:
                    state = Qt.CheckState.Unchecked
                item.setCheckState(state)
        elif isinstance(editor, QComboBox):
            editor.setCurrentText(str(value))
        else:
            editor.setText(str(value))


class Fields(QWidget):
    """Some fields, one below the other."""

    def __init__(self, fields: Sequence[Field], choices: Choices) -> None:
        super().__init__()
        layout = QFormLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setFieldGrowthPolicy(QFormLayout.FieldGrowthPolicy.AllNonFixedFieldsGrow)
        self.widgets = {item.name: FieldWidget(item, choices) for item in fields}
        for item in fields:
            label = QLabel(f"{item.label}{' *' if item.required else ''}")
            layout.addRow(label, self.widgets[item.name])
            if item.help:
                layout.addRow("", small_text(item.help))

    def values(self) -> dict:
        return {name: widget.value for name, widget in self.widgets.items()}

    def fill(self, values: Mapping) -> None:
        for name, widget in self.widgets.items():
            widget.value = values.get(name) or ""


class Movements(QWidget):
    """The movements of a form: a list of them, and the fields of the chosen one."""

    def __init__(self, form: Form, choices: Choices) -> None:
        super().__init__()
        self._label = form.movement_label
        self._values: list[dict] = []
        self._shown: int | None = None
        row = QHBoxLayout(self)
        row.setContentsMargins(0, 0, 0, 0)
        left = QVBoxLayout()
        self.names = QListWidget()
        self.names.setMaximumWidth(180)
        left.addWidget(self.names)
        buttons = QHBoxLayout()
        self.add_button = QPushButton(f"Add a {self._label.lower()}")
        self.remove_button = QPushButton("Remove")
        for button, slot in (
            (self.add_button, self.add),
            (self.remove_button, self.remove),
        ):
            button.setAutoDefault(False)
            button.clicked.connect(slot)
            buttons.addWidget(button)
        left.addLayout(buttons)
        row.addLayout(left)
        self.fields = Fields(form.movement, choices)
        row.addWidget(self.fields, stretch=1)
        name = self.fields.widgets["name"].editor
        if isinstance(name, QLineEdit):
            name.textChanged.connect(self._renamed)
        self.names.currentRowChanged.connect(self._show)
        self._show(-1)

    def add(self) -> None:
        self._values.append({})
        self.names.addItem(f"{self._label} {len(self._values)}")
        self.names.setCurrentRow(len(self._values) - 1)
        self.fields.widgets["name"].editor.setFocus()

    def remove(self) -> None:
        row = self.names.currentRow()
        if row < 0:
            return
        self._shown = None  # its values go with it
        del self._values[row]
        self.names.takeItem(row)
        self._show(self.names.currentRow())

    def _keep(self) -> None:
        if self._shown is not None:
            self._values[self._shown] = self.fields.values()

    def _show(self, row: int) -> None:
        self._keep()
        self._shown = None
        self.fields.fill(self._values[row] if row >= 0 else {})
        self._shown = row if row >= 0 else None
        self.fields.setEnabled(row >= 0)
        self.remove_button.setEnabled(row >= 0)

    def _renamed(self, name: str) -> None:
        if self._shown is not None:
            self.names.item(self._shown).setText(
                name or f"{self._label} {self._shown + 1}"
            )

    def values(self) -> list[dict]:
        self._keep()
        return list(self._values)
