"""The editor of the files of a page, with its buttons."""

from collections.abc import Sequence
from pathlib import Path

from PySide6.QtCore import Qt, QTimer, Signal
from PySide6.QtGui import QKeySequence, QShortcut
from PySide6.QtWidgets import (
    QComboBox,
    QHBoxLayout,
    QLineEdit,
    QMessageBox,
    QPushButton,
    QVBoxLayout,
    QWidget,
)

from debussy.core.config.loading import YAML_SUFFIXES, composition_type_of
from debussy.interface.gui.pages.files.code import CodeEditor
from debussy.interface.gui.pages.files.colors import LANGUAGES
from debussy.interface.gui.pages.files.completion import (
    Suggestions,
    yaml_suggestions,
)
from debussy.interface.gui.pages.files.opening import OpenButton
from debussy.interface.gui.pages.files.texts import FileChanged, Text, Texts
from debussy.interface.gui.widgets import Problem, small_text
from debussy.pipeline.yaml_keys import mistakes, syntax_mistake

_WAIT_MS = 400


class TextPanel(QWidget):
    """Changes a file, or one of some files. Nothing is written before **Save**."""

    #: The path of the file that has new text.
    saved = Signal(object)

    def __init__(self, texts: Texts, connections=lambda: ()) -> None:
        super().__init__()
        self._texts = texts
        self._connections = connections
        self.path = Path()
        self._text: Text | None = None
        self._busy = False
        self.editor = CodeEditor()
        self.undo_button = QPushButton("Undo")
        self.redo_button = QPushButton("Redo")
        self.save_button = QPushButton("Save")
        self.note = small_text()
        self.files = QComboBox()
        self.files.activated.connect(lambda _: self.show_file(self.files.currentData()))
        self.search = QLineEdit(placeholderText="Find")
        self.search.setClearButtonEnabled(True)
        self.search.setMaximumWidth(180)
        self.search.returnPressed.connect(self.find_next)
        header = QHBoxLayout()
        for button, slot in (
            (self.undo_button, self.editor.undo),
            (self.redo_button, self.editor.redo),
            (self.save_button, self.save),
        ):
            button.clicked.connect(lambda _=False, slot=slot: slot())
            header.addWidget(button)
        header.addWidget(self.note, stretch=1)
        for widget in (self.files, self.search, OpenButton(self)):
            header.addWidget(widget)
        for keys, slot in (
            (QKeySequence.StandardKey.Save, self.save),
            (QKeySequence.StandardKey.Find, self._start_find),
        ):
            shortcut = QShortcut(QKeySequence(keys), self, slot)
            shortcut.setContext(Qt.ShortcutContext.WidgetWithChildrenShortcut)
        self.problem = Problem()
        self.place = small_text()
        footer = QHBoxLayout()
        footer.addWidget(self.problem, stretch=1)
        footer.addStretch()
        footer.addWidget(self.place)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(6, 6, 6, 6)
        layout.addLayout(header)
        layout.addWidget(self.editor, stretch=1)
        layout.addLayout(footer)
        self._timer = QTimer(self, interval=_WAIT_MS, singleShot=True)
        self._timer.timeout.connect(self.check)
        self.editor.textChanged.connect(self._changed)
        self.editor.cursorPositionChanged.connect(self._moved)

    def show_files(self, paths: Sequence[Path], folder: Path) -> None:
        """Offer the texts of ``paths``, and show the first one, or the one that shows."""
        texts = [path for path in paths if path.suffix.lower() in LANGUAGES]
        self.files.clear()
        for path in texts:
            self.files.addItem(path.relative_to(folder).as_posix(), path)
        self.files.setVisible(len(texts) > 1)
        self.show_file(self.path if self.path in texts else paths[0])

    def show_file(self, path: Path) -> None:
        """Show a file, or what the user was changing in it."""
        self.files.setCurrentIndex(self.files.findData(path))
        text = self._texts.open(path)
        if text is not self._text:
            self.path, self._text = path, text
            self.editor.setDocument(text.document)
            self.editor.setReadOnly(bool(text.read_only))
            is_pipeline = composition_type_of(path) is not None
            self.editor.suggest = self._suggest if is_pipeline else None
        self.files.setVisible(self.files.count() > 1)
        self.check()
        self._changed()
        self._moved()

    def _suggest(self, text: str, position: int) -> Suggestions | None:
        return yaml_suggestions(text, position, self._connections())

    def set_busy(self, busy: bool) -> None:
        """While something runs, the file stays as the run reads it."""
        self._busy = busy
        self._changed()

    def _changed(self) -> None:
        text = self._text
        document = self.editor.document()
        changed = text is not None and text.is_changed
        self.undo_button.setEnabled(document.isUndoAvailable())
        self.redo_button.setEnabled(document.isRedoAvailable())
        self.save_button.setEnabled(changed and not self._busy)
        note = "Not saved yet" if changed else ""
        self.note.setText(text.read_only if text and text.read_only else note)
        self._timer.start()

    def _moved(self) -> None:
        cursor = self.editor.textCursor()
        line, column = cursor.blockNumber() + 1, cursor.positionInBlock() + 1
        self.place.setText(f"Line {line}, column {column}")

    def check(self) -> None:
        """Mark what is wrong in a YAML file."""
        self._timer.stop()
        found = []
        if self.path.suffix.lower() in YAML_SUFFIXES:
            content = self.editor.toPlainText()
            if self.editor.suggest is not None:
                found = mistakes(content)
            elif one := syntax_mistake(content):
                found = [one]
        self.editor.show_mistakes(found)
        self.problem.say(
            f"Line {found[0].line + 1}: {found[0].message}" if found else ""
        )

    # -- find --------------------------------------------------------------
    def _start_find(self) -> None:
        self.search.setFocus()
        self.search.selectAll()

    def find_next(self) -> None:
        """Go to the next place with the text, and after the last one, to the first."""
        wanted = self.search.text()
        if not wanted or self.editor.find(wanted):
            return
        start = self.editor.textCursor()
        self.editor.moveCursor(start.MoveOperation.Start)
        if not self.editor.find(wanted):
            self.editor.setTextCursor(start)
            self.problem.say(f"“{wanted}” is not in this file")

    # -- save --------------------------------------------------------------
    def save(self) -> None:
        if not self.save_button.isEnabled():
            return
        try:
            self._texts.save(self.path)
        except FileChanged as error:
            if not self._replace(str(error)):
                return
        except OSError as error:
            self.problem.say(str(error))
            return
        self._changed()
        self.saved.emit(self.path)

    def _replace(self, why: str) -> bool:
        """Ask which text stays. Whether the one of the editor is in the file."""
        button = QMessageBox.StandardButton
        found = QMessageBox.question(
            self,
            "Which text stays?",
            f"{why} after you opened it here. Save writes your text over it, and Discard "
            "shows the text of the file.",
            button.Save | button.Discard | button.Cancel,
        )
        if found is button.Discard:
            self._texts.forget(self.path)
            self.show_file(self.path)
        if found is not button.Save:
            return False
        self._texts.save(self.path, replace=True)
        return True
