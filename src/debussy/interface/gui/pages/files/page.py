"""A file of the project."""

from pathlib import Path

from PySide6.QtWidgets import QVBoxLayout, QWidget

from debussy.interface.gui.pages.files.panel import TextPanel
from debussy.interface.gui.widgets import title_label


class FilePage(QWidget):
    """The text of a file, to change it."""

    def __init__(self, text: TextPanel) -> None:
        super().__init__()
        self.title = title_label("", 1)
        self.text = text
        layout = QVBoxLayout(self)
        layout.addWidget(self.title)
        layout.addWidget(self.text)

    def show_file(self, path: Path, name: str) -> None:
        self.title.setText(name)
        self.text.show_file(path)
