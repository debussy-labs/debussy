"""The window of a connection."""

import json
import re
from collections.abc import Callable
from pathlib import Path

from PySide6.QtWidgets import (
    QCheckBox,
    QComboBox,
    QDialog,
    QDialogButtonBox,
    QFileDialog,
    QFormLayout,
    QHBoxLayout,
    QLineEdit,
    QPlainTextEdit,
    QPushButton,
    QVBoxLayout,
    QWidget,
)

from debussy.application.connections import SETTINGS, read_settings
from debussy.application.errors import USER_ERRORS, ApplicationError, error_message
from debussy.application.sample import create_sample_database
from debussy.connections import saved
from debussy.interface.gui import jobs
from debussy.interface.gui.connections import Connections
from debussy.interface.gui.process import Job
from debussy.interface.gui.widgets import Problem, small_text, wrapped
from debussy.routing import rdbms

#: The type of a new connection: it needs no server.
_FIRST_TYPE = "sqlite"
_IN_THE_VAULT = "In the vault. Fill it in to change it"


class ConnectionDialog(QDialog):
    """Set a connection, until the app closes or on this machine."""

    def __init__(
        self, connections: Connections, name: str = "", parent: QWidget | None = None
    ) -> None:
        super().__init__(parent)
        self._connections = connections
        self.setWindowTitle("Connection")
        self.setMinimumWidth(580)
        layout = QVBoxLayout(self)
        layout.addWidget(
            wrapped(
                "How to reach a database. The pipelines name it, and never have its "
                "password."
            )
        )
        form = QFormLayout()
        self.name = QComboBox(editable=True)
        self.name.addItems(connections.names())
        self.type = QComboBox(editable=True)
        types = set(rdbms.names().values())
        self.type.addItems(sorted(types, key=lambda kind: (kind != _FIRST_TYPE, kind)))
        form.addRow("Name *", self.name)
        form.addRow("", small_text("A name of your choice, such as shop_db."))
        form.addRow("Type *", self.type)
        self.settings = {key: QLineEdit() for key in SETTINGS}
        self.settings["password"].setEchoMode(QLineEdit.EchoMode.Password)
        self.settings["host"].setPlaceholderText("localhost")
        #: The port that the window proposed, which another type replaces.
        self._proposed = ""
        for key, editor in self.settings.items():
            form.addRow(key.capitalize(), editor)
        self.file_buttons = {}
        row = QHBoxLayout()
        for text, tip, slot in (
            ("Browse...", "Choose the file of a database", self._browse),
            ("New, empty...", "For a pipeline to write in", self._create_empty),
            (
                "New, with sample data...",
                "The customers, products and orders of a shop, to try Debussy",
                self._create_sample,
            ),
        ):
            button = QPushButton(text, autoDefault=False)
            button.setToolTip(tip)
            button.clicked.connect(slot)
            row.addWidget(button)
            self.file_buttons[text] = button
        self._browse_row = form.rowCount()
        form.addRow("", row)
        self._form = form
        self.others = QPlainTextEdit(placeholderText='{"schema": "sales"}')
        self.others.setMaximumHeight(60)
        form.addRow("Other settings, as JSON", self.others)
        layout.addLayout(form)
        self.keep = QCheckBox("Save it on this computer")
        reason = saved.no_vault()
        self.keep.setEnabled(not reason)
        self.keep.setChecked(not reason)
        layout.addWidget(self.keep)
        layout.addWidget(
            small_text(
                f"{reason}, so the connection is set until you close the app."
                if reason
                else "The password goes to the vault of the system, never to a file. "
                "The command and every project find the connection too."
            )
        )
        self.problem = Problem()
        layout.addWidget(self.problem)
        self.status = small_text()
        layout.addWidget(self.status)
        self._job: Job | None = None
        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Cancel)
        buttons.addButton("Set", QDialogButtonBox.ButtonRole.AcceptRole)
        self.try_button = buttons.addButton(
            "Test", QDialogButtonBox.ButtonRole.ActionRole
        )
        self.try_button.clicked.connect(self._try)
        self.remove_button = buttons.addButton(
            "Remove", QDialogButtonBox.ButtonRole.DestructiveRole
        )
        self.remove_button.clicked.connect(self._remove)
        for button in (self.try_button, self.remove_button):
            button.setAutoDefault(False)
        buttons.accepted.connect(self._set)
        buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)
        self.name.currentTextChanged.connect(self._fill)
        self.type.currentTextChanged.connect(self._choose_type)
        self.name.setCurrentText(name)
        self._fill(name)
        self._choose_type(self.type.currentText())

    def _fill(self, name: str) -> None:
        """Show the settings of a connection that the app knows."""
        known = self._connections
        hides = known.is_saved(name) and not known.in_memory(name)
        self.remove_button.setEnabled(known.is_saved(name) or known.in_memory(name))
        self.settings["password"].setPlaceholderText(_IN_THE_VAULT if hides else "")
        settings = dict(known.settings(name)) if name.strip() else {}
        if not settings:  # a new name keeps what the user filled already
            return
        if self.keep.isEnabled():  # what is only in memory stays there, until asked
            self.keep.setChecked(not known.in_memory(name))
        if "type" in settings:
            self.type.setCurrentText(settings.pop("type"))
        for key, editor in self.settings.items():
            editor.setText(str(settings.pop(key, "")))
        self.others.setPlainText(json.dumps(settings) if settings else "")

    def _choose_type(self, kind: str) -> None:
        """Show the settings that the type has, and propose its port."""
        entry = rdbms.find(kind.strip())
        is_file = bool(getattr(entry, "IS_FILE", False))
        for key, editor in self.settings.items():
            self._form.setRowVisible(editor, is_file == (key == "path"))
        self._form.setRowVisible(self._browse_row, is_file)
        port = self.settings["port"]
        if port.text() in ("", self._proposed):
            self._proposed = str(getattr(entry, "PORT", ""))
            port.setText(self._proposed)
        self.adjustSize()

    def _browse(self) -> None:
        path, _ = QFileDialog.getOpenFileName(self, "The file of the database")
        if path:
            self._use_file(Path(path))

    def _use_file(self, path: Path) -> None:
        """Fill the path, and a name for the connection when it has none."""
        self.settings["path"].setText(str(path))
        if not self.name.currentText().strip():
            self.name.setCurrentText(re.sub(r"\W+", "_", path.stem).lower())

    def _create_empty(self) -> None:
        # An empty file is a SQLite database without tables.
        self._create(lambda path: path.touch(exist_ok=False))

    def _create_sample(self) -> None:
        self._create(create_sample_database)

    def _create(self, create: Callable[[Path], None]) -> None:
        """Ask for a file that does not exist, and ``create`` a database in it."""
        found, _ = QFileDialog.getSaveFileName(
            self,
            "The file of the new database",
            str(Path.home() / "sample.db"),
            options=QFileDialog.Option.DontConfirmOverwrite,
        )
        if not found:
            return
        path = Path(found)
        try:
            create(path)
        except FileExistsError:
            self.problem.say(f"{path} exists: give another name to the database")
        except (ApplicationError, OSError) as error:
            self.problem.say(str(error))
        else:
            self.problem.say("")
            self._use_file(path)

    def _given(self) -> dict[str, str]:
        """What the fields of the type have."""
        settings = {"type": self.type.currentText().strip()}
        settings.update(
            (key, editor.text())
            for key, editor in self.settings.items()
            if self._form.isRowVisible(editor)
        )
        return settings

    def _try(self) -> None:
        """Connect to the database, with what the window has now."""
        self.problem.say("")
        name = self.name.currentText()
        try:
            settings = read_settings(self._given(), self.others.toPlainText())
            settings = self._connections.complete(name, settings)
        except USER_ERRORS as error:
            self.problem.say(error_message(error))
            return
        self._job = Job(jobs.TryConnection(name, settings), None, {}, self)
        self._job.done.connect(self._tried)
        self._job.failed.connect(lambda failure: self._tried(None, failure.message))
        self._job.cancelled.connect(lambda: self._tried(None))
        self.try_button.setEnabled(False)
        self.status.setText("Connecting...")
        self._job.start()

    def _tried(self, tables: int | None, problem: str = "") -> None:
        self.try_button.setEnabled(True)
        self.problem.say(problem)
        self.status.setText("" if tables is None else f"It works (tables: {tables})")

    def done(self, result: int) -> None:
        """Close the window, and stop a test that has not ended."""
        if self._job is not None:
            self._job.cancel()
        super().done(result)

    def _remove(self) -> None:
        try:
            self._connections.remove(self.name.currentText())
        except USER_ERRORS as error:
            self.problem.say(error_message(error))
        else:
            self.accept()

    def _set(self) -> None:
        try:
            self._connections.set(
                self.name.currentText(),
                self._given(),
                self.others.toPlainText(),
                keep=self.keep.isChecked(),
            )
        except USER_ERRORS as error:
            self.problem.say(error_message(error))
        else:
            self.accept()
