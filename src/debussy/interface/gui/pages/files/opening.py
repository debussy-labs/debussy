"""The button that opens a file in the editor that the user chose."""

from pathlib import Path
from typing import Protocol

from PySide6.QtCore import QProcess, QUrl
from PySide6.QtGui import QAction, QActionGroup, QDesktopServices
from PySide6.QtWidgets import QFileDialog, QMenu, QMessageBox, QToolButton

from debussy.core.local import WINDOWS
from debussy.interface.gui.pages.files.editors import (
    Editor,
    editor_at,
    installed_editors,
)
from debussy.interface.gui.settings import settings

_KEY = "editor"
#: What is saved for the app that the system has for the file.
_SYSTEM = "system"


class _Page(Protocol):
    path: Path


def _saved() -> str:
    """The path of the editor that the user chose, ``_SYSTEM``, or nothing."""
    found = str(settings().value(_KEY) or "")
    return found if found == _SYSTEM or (found and Path(found).exists()) else ""


class OpenButton(QToolButton):
    """Opens the file of ``page``. The first time, it asks in which editor."""

    def __init__(self, page: _Page) -> None:
        super().__init__()
        self._page = page
        self.choices = QMenu(self)
        self.choices.aboutToShow.connect(self._list)
        self.setMenu(self.choices)
        self.setToolTip("Change the file in another app. The arrow has the others")
        self.clicked.connect(self.open)
        self._show_choice()

    def showEvent(self, event) -> None:
        """The user may have chosen in the button of another page."""
        self._show_choice()
        super().showEvent(event)

    def _show_choice(self) -> None:
        choice = _saved()
        mode = QToolButton.ToolButtonPopupMode
        # With no choice yet, a click shows the menu.
        self.setPopupMode(mode.MenuButtonPopup if choice else mode.InstantPopup)
        if choice and choice != _SYSTEM:
            self.setText(f"Open in {editor_at(Path(choice)).name}")
        else:
            self.setText("Open in an editor")

    def _list(self) -> None:
        self.choices.clear()
        group = QActionGroup(self.choices)
        choice = _saved()
        editors = installed_editors()
        if choice and choice != _SYSTEM:
            chosen = editor_at(Path(choice))
            if chosen not in editors:
                editors.append(chosen)
        for editor in editors:
            self._add(editor.name, str(editor.path), group)
        self.choices.addSeparator()
        self._add("The app of the system for the file", _SYSTEM, group)
        self.choices.addAction("Another app...", self._find)

    def _add(self, name: str, choice: str, group: QActionGroup) -> QAction:
        action = self.choices.addAction(name)
        action.setCheckable(True)
        action.setChecked(choice == _saved())
        action.triggered.connect(lambda: self._choose(choice))
        group.addAction(action)
        return action

    def _find(self) -> None:
        path, _ = QFileDialog.getOpenFileName(
            self, "Choose an app", "", "Apps (*.exe)" if WINDOWS else ""
        )
        if path:
            self._choose(str(Path(path)))

    def _choose(self, choice: str) -> None:
        """Keep the choice for the next times, and open the file."""
        settings().setValue(_KEY, choice)
        self._show_choice()
        self.open()

    def open(self) -> None:
        choice, file = _saved(), self._page.path
        if choice == _SYSTEM:
            opened, name = QDesktopServices.openUrl(QUrl.fromLocalFile(str(file))), ""
        else:
            editor: Editor = editor_at(Path(choice))
            name = editor.name
            opened, _ = QProcess.startDetached(*editor.command(file))
        if not opened:
            QMessageBox.warning(
                self,
                "The file did not open",
                f"{name or 'The system'} did not open {file}. Choose another app in the "
                "arrow of the button.",
            )
