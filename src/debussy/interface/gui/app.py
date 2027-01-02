"""Start the app."""

from pathlib import Path

from PySide6.QtWidgets import QApplication

from debussy.interface.gui import theme
from debussy.interface.gui.window import Window


def start(arguments: list[str]) -> int:
    application = QApplication(arguments[:1])
    application.setApplicationName("Debussy")
    application.setStyle("Fusion")
    theme.apply(theme.saved())
    window = Window()
    if len(arguments) > 1:
        window.open_project(Path(arguments[1]))
    window.show()
    return application.exec()
