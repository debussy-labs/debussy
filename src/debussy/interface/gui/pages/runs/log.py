"""The log of a run, with what the user looks for in it."""

import re
from pathlib import Path

from PySide6.QtGui import QFontDatabase, QTextCursor
from PySide6.QtWidgets import (
    QComboBox,
    QFileDialog,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QPlainTextEdit,
    QPushButton,
    QVBoxLayout,
    QWidget,
)

#: The start of a record. The lines after it, such as a traceback, are of it too.
_RECORD = re.compile(r"(?m)^(?=\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3} [A-Z]+ )")
_LEVEL = re.compile(r"^\S+ \S+ (WARNING|ERROR|CRITICAL) ")
_ERROR = re.compile(r"^\S+ \S+ (?:ERROR|CRITICAL) .*")
ALL, PROBLEMS = "Everything", "Warnings and errors"
_NO_LOG = (
    "This run has no log: it is from before Debussy kept them, or its file was deleted."
)


def problems(text: str) -> str:
    """The records that are a warning or an error."""
    return "".join(part for part in _RECORD.split(text) if _LEVEL.match(part))


class LogView(QWidget):
    def __init__(self) -> None:
        super().__init__()
        self._path: Path | None = None
        #: The bytes of the file that were read.
        self._read = 0
        self._text = ""
        self.shown = QComboBox()
        self.shown.addItems([ALL, PROBLEMS])
        self.shown.currentTextChanged.connect(lambda _: self._render())
        self.words = QLineEdit(placeholderText="Find in the log")
        self.words.setClearButtonEnabled(True)
        self.words.returnPressed.connect(self.find_next)
        self.next_button = QPushButton("Next")
        self.next_button.clicked.connect(self.find_next)
        self.error_button = QPushButton("Go to the error")
        self.error_button.clicked.connect(self.go_to_error)
        self.save_button = QPushButton("Save as...")
        self.save_button.clicked.connect(self.save)
        self.found = QLabel()
        self.text = QPlainTextEdit(readOnly=True)
        self.text.setLineWrapMode(QPlainTextEdit.LineWrapMode.NoWrap)
        self.text.setFont(QFontDatabase.systemFont(QFontDatabase.SystemFont.FixedFont))
        row = QHBoxLayout()
        for widget in (self.shown, self.words, self.next_button, self.found):
            row.addWidget(widget, stretch=1 if widget is self.words else 0)
        row.addWidget(self.error_button)
        row.addWidget(self.save_button)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 6, 0, 0)
        layout.addLayout(row)
        layout.addWidget(self.text, stretch=1)

    def show_file(self, path: Path | None) -> None:
        """Show the log of ``path``, from its start."""
        self._path, self._read, self._text = path, 0, ""
        self.found.clear()
        self.text.clear()
        self._render()
        self.read_more()

    def read_more(self) -> None:
        """Add what the file got since the last time, in whole lines."""
        if self._path is None or not self._path.is_file():
            return
        with self._path.open("rb") as file:
            file.seek(self._read)
            new = file.read()
        new = new[: new.rfind(b"\n") + 1]
        if not new:
            return
        self._read += len(new)
        # Python writes the line breaks of the system.
        text = new.decode(errors="replace").replace("\r\n", "\n")
        self._text += text
        if self.shown.currentText() == ALL and not self.text.document().isEmpty():
            bar = self.text.verticalScrollBar()
            at_end = bar.value() == bar.maximum()
            cursor = QTextCursor(self.text.document())
            cursor.movePosition(QTextCursor.MoveOperation.End)
            cursor.insertText(text)
            if at_end:
                bar.setValue(bar.maximum())
            self._enable()
        else:
            self._render()

    def _render(self) -> None:
        only = self.shown.currentText() == PROBLEMS
        self.text.setPlainText(problems(self._text) if only else self._text)
        missing = self._path is not None and not self._path.is_file()
        self.text.setPlaceholderText(
            _NO_LOG if missing else "No warning and no error." if only else ""
        )
        self._enable()

    def _enable(self) -> None:
        for widget in (self.shown, self.words, self.next_button, self.save_button):
            widget.setEnabled(bool(self._text))
        self.error_button.setEnabled(self._error() is not None)

    def _error(self) -> str | None:
        """The first line of the last error, which is the one that ended the run."""
        for part in reversed(_RECORD.split(self._text)):
            if line := _ERROR.match(part):
                return line[0]
        return None

    def find_next(self) -> None:
        """Mark the next place with the words, and go on from the start at the end."""
        words = self.words.text()
        if not words:
            return
        found = self.text.find(words)
        if not found:
            self.text.moveCursor(QTextCursor.MoveOperation.Start)
            found = self.text.find(words)
        self.found.setText("" if found else "Not found")

    def go_to_error(self) -> None:
        line = self._error()
        if line is None:
            return
        self.text.moveCursor(QTextCursor.MoveOperation.Start)
        self.text.find(line)
        self.text.centerCursor()

    def save(self) -> None:
        name = self._path.name if self._path else "run.log"
        chosen, _ = QFileDialog.getSaveFileName(self, "Save the log", name)
        if chosen:
            Path(chosen).write_text(self._text, encoding="utf-8")
