"""The text of a file."""

from pathlib import Path

from PySide6.QtGui import QFontDatabase
from PySide6.QtWidgets import QHBoxLayout, QPlainTextEdit, QVBoxLayout, QWidget

from debussy.interface.gui.pages.opening import OpenButton
from debussy.interface.gui.widgets import title_label

#: What shows of a file, in characters: a log or a data file may be large.
_MOST_TEXT = 200_000


class FilePage(QWidget):
    """The text of a file, to read."""

    def __init__(self) -> None:
        super().__init__()
        self.path = Path()
        self.title = title_label("", 1)
        self.text = QPlainTextEdit(readOnly=True)
        self.text.setFont(QFontDatabase.systemFont(QFontDatabase.SystemFont.FixedFont))
        self.text.setLineWrapMode(QPlainTextEdit.LineWrapMode.NoWrap)
        header = QHBoxLayout()
        header.addWidget(self.title, stretch=1)
        header.addWidget(OpenButton(self))
        layout = QVBoxLayout(self)
        layout.addLayout(header)
        layout.addWidget(self.text)

    def show_file(self, path: Path, name: str) -> None:
        self.path = path
        self.title.setText(name)
        with path.open(encoding="utf-8", errors="replace") as file:
            text = file.read(_MOST_TEXT + 1)
        if len(text) > _MOST_TEXT:
            text = f"{text[:_MOST_TEXT]}\n\n... The file goes on: open it in an editor."
        if "\0" in text:
            text = "This file is not a text."
        self.text.setPlainText(text)
