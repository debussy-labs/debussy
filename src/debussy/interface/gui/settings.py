"""What the app keeps about the user, and never about a project."""

from PySide6.QtCore import QSettings


def settings() -> QSettings:
    return QSettings("debussy-labs", "debussy-gui")
