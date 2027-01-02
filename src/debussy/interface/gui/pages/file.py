"""The text of a file."""

from pathlib import Path

from PySide6.QtGui import QFontDatabase
from PySide6.QtWidgets import QHBoxLayout, QPlainTextEdit, QVBoxLayout, QWidget

from debussy.interface.gui.pages.opening import OpenButton
from debussy.interface.gui.widgets import title_label

#: What shows of a file, in characters: a log or a data file may be large.
_MOST_TEXT = 200_000


class FileText(QPlainTextEdit):
    """What is in a file, to read only."""

    def __init__(self) -> None:
        super().__init__(readOnly=True)
        self.setFont(QFontDatabase.systemFont(QFontDatabase.SystemFont.FixedFont))
        self.setLineWrapMode(QPlainTextEdit.LineWrapMode.NoWrap)

    def read(self, path: Path) -> None:
        with path.open(encoding="utf-8", errors="replace") as file:
            text = file.read(_MOST_TEXT + 1)
        if len(text) > _MOST_TEXT:
            text = f"{text[:_MOST_TEXT]}\n\n... The file goes on: open it in an editor."
        if "\0" in text:
            text = "This file is not a text."
        self.setPlainText(text)


class FilePage(QWidget):
    """The text of a file, to read."""

    def __init__(self) -> None:
        super().__init__()
        self.path = Path()
        self.title = title_label("", 1)
        self.text = FileText()
        header = QHBoxLayout()
        header.addWidget(self.title, stretch=1)
        header.addWidget(OpenButton(self))
        layout = QVBoxLayout(self)
        layout.addLayout(header)
        layout.addWidget(self.text)

    def show_file(self, path: Path, name: str) -> None:
        self.path = path
        self.title.setText(name)
        self.text.read(path)
