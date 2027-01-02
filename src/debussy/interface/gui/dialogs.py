"""The windows that ask something."""

import datetime as dt
import json
import re
from collections.abc import Callable
from pathlib import Path

from PySide6.QtCore import QDate, Qt
from PySide6.QtWidgets import (
    QCheckBox,
    QComboBox,
    QDateEdit,
    QDialog,
    QDialogButtonBox,
    QFileDialog,
    QFormLayout,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QListWidget,
    QPlainTextEdit,
    QPushButton,
    QScrollArea,
    QSplitter,
    QStackedWidget,
    QTreeWidget,
    QTreeWidgetItem,
    QVBoxLayout,
    QWidget,
)

from debussy.application.errors import ApplicationError
from debussy.application.sample import create_sample_database
from debussy.core.config.environment.scaffold import provider_scaffolds
from debussy.interface.gui import jobs
from debussy.interface.gui.connections import SETTINGS, Connections
from debussy.interface.gui.forms import Field, Form, FormError, Kind, forms, read
from debussy.interface.gui.process import Job
from debussy.interface.gui.schedule.editor import ScheduleEditor
from debussy.interface.gui.widgets import (
    Choices,
    Fields,
    FieldWidget,
    Movements,
    Problem,
    check_list,
    checked_names,
    small_text,
)
from debussy.routing import rdbms

_ACCEPT = QDialogButtonBox.ButtonRole.AcceptRole
#: The type of a new connection: it needs no server.
_FIRST_TYPE = "sqlite"
_PLATFORMS = {
    "none": "This machine, with no cloud (DuckDB and local folders)",
    "gcp": "Google Cloud",
    "aws": "AWS",
    "azure": "Azure",
}


def _wrapped(text: str) -> QLabel:
    label = QLabel(text)
    label.setWordWrap(True)
    label.setTextFormat(Qt.TextFormat.PlainText)
    return label


class QuestionDialog(QDialog):
    """A question of a use case."""

    def __init__(self, question: jobs.Question, parent: QWidget | None = None) -> None:
        super().__init__(parent)
        self.question = question
        #: Whether the questions after this one take their defaults.
        self.accept_rest = False
        self.setWindowTitle("Debussy")
        self.setMinimumWidth(460)
        layout = QVBoxLayout(self)
        layout.addWidget(_wrapped(question.text))
        self.editor: QListWidget | QComboBox | QLineEdit
        if question.several:
            self.editor = check_list(question.choices, checked=True)
        elif question.choices:
            self.editor = QComboBox()
            self.editor.setEditable(not question.only_choices)
            self.editor.addItems(list(question.choices))
            self.editor.setCurrentText(question.default)
        else:
            self.editor = QLineEdit(question.default)
            if question.when_empty:
                self.editor.setPlaceholderText(f"empty: {question.when_empty}")
        layout.addWidget(self.editor)
        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Cancel)
        self.ok = buttons.addButton("Continue", _ACCEPT)
        self.ok.setDefault(True)
        if not question.required:
            rest = buttons.addButton(
                "Accept this and the rest", QDialogButtonBox.ButtonRole.ActionRole
            )
            rest.setAutoDefault(False)
            rest.setToolTip("Take what Debussy proposes for the questions that follow")
            rest.clicked.connect(self._accept_rest)
        buttons.accepted.connect(self.accept)
        buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)
        if question.required and isinstance(self.editor, QLineEdit):
            self.ok.setEnabled(False)
            self.editor.textChanged.connect(
                lambda text: self.ok.setEnabled(bool(text.strip()))
            )

    def _accept_rest(self) -> None:
        self.accept_rest = True
        self.accept()

    def answer(self) -> str | list[str]:
        if isinstance(self.editor, QListWidget):
            return checked_names(self.editor)
        if isinstance(self.editor, QComboBox):
            return self.editor.currentText()
        return self.editor.text()


class Answers:
    """Answers the questions of a job, each in a window over ``parent``."""

    def __init__(self, job: Job, parent: QWidget) -> None:
        self._job = job
        self._parent = parent
        self._accept_rest = False
        job.asked.connect(self._ask)

    def _ask(self, question: jobs.Question) -> None:
        if self._accept_rest and not question.required:
            default = list(question.choices) if question.several else question.default
            self._job.reply(default)
            return
        dialog = QuestionDialog(question, self._parent)
        if not dialog.exec():
            self._job.cancel()
            return
        self._accept_rest = self._accept_rest or dialog.accept_rest
        self._job.reply(dialog.answer())


class ConnectionDialog(QDialog):
    """Set a connection for this session."""

    def __init__(
        self, connections: Connections, name: str = "", parent: QWidget | None = None
    ) -> None:
        super().__init__(parent)
        self._connections = connections
        self.setWindowTitle("Connection")
        self.setMinimumWidth(580)
        layout = QVBoxLayout(self)
        layout.addWidget(
            _wrapped(
                "How to reach a database. The pipelines name it, and Debussy keeps it "
                "until you close the app, and never writes it to a file."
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
        self.problem = Problem()
        layout.addWidget(self.problem)
        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Cancel)
        buttons.addButton("Set", _ACCEPT)
        buttons.accepted.connect(self._set)
        buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)
        self.name.currentTextChanged.connect(self._fill)
        self.type.currentTextChanged.connect(self._choose_type)
        self.name.setCurrentText(name)
        self._fill(name)
        self._choose_type(self.type.currentText())

    def _fill(self, name: str) -> None:
        """Show the settings of a connection of this session."""
        settings = self._connections.settings(name) if name.strip() else {}
        if not settings:  # a new name keeps what the user filled already
            return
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

    def _set(self) -> None:
        settings = {"type": self.type.currentText().strip()}
        settings.update(
            (key, editor.text())
            for key, editor in self.settings.items()
            if self._form.isRowVisible(editor)
        )
        try:
            self._connections.set(
                self.name.currentText(), settings, self.others.toPlainText()
            )
        except ApplicationError as error:
            self.problem.say(str(error))
        else:
            self.accept()


class _JobDialog(QDialog):
    """A window whose button starts a job, and that closes when it is done."""

    def __init__(self, button: str, parent: QWidget | None) -> None:
        super().__init__(parent)
        self.result_of_job: object = None
        #: What the use case said to the user.
        self.notes: list[str] = []
        self.problem = Problem()
        self.status = QLabel()
        self.buttons = QDialogButtonBox()
        self.start_button = self.buttons.addButton(button, _ACCEPT)
        self.cancel_button = self.buttons.addButton(
            QDialogButtonBox.StandardButton.Cancel
        )
        self.buttons.accepted.connect(self._start)
        self.buttons.rejected.connect(self.reject)
        self._job: Job | None = None
        self._answers: Answers | None = None

    def _add_footer(self, layout: QVBoxLayout) -> None:
        for widget in (self.problem, self.status, self.buttons):
            layout.addWidget(widget)

    def make_job(self) -> Job:
        """The job of what the window has. A ``FormError`` says what is missing."""
        raise NotImplementedError

    def set_connection(self, name: str) -> bool:
        """Ask for the connection that the job needs. Whether the user set it."""
        return False

    def _start(self) -> None:
        self.problem.say("")
        try:
            job = self.make_job()
        except FormError as error:
            self.problem.say(str(error))
            return
        self.notes = []
        self._job = job
        self._answers = Answers(job, self)
        job.told.connect(self.notes.append)
        job.done.connect(self._done)
        job.failed.connect(self._failed)
        job.cancelled.connect(lambda: self._stopped(""))
        self.start_button.setEnabled(False)
        self.status.setText("Working...")
        job.start()

    def _stopped(self, text: str) -> None:
        self._job = None
        self.start_button.setEnabled(True)
        self.status.setText("")
        self.problem.say(text)

    def _done(self, result: object) -> None:
        self._stopped("")
        self.result_of_job = result
        self.accept()

    def _failed(self, failure: jobs.Failure) -> None:
        self._stopped(failure.message)
        if failure.unset and self.set_connection(failure.unset.connection):
            self._start()

    def reject(self) -> None:
        """Cancel the job, or close the window when there is none."""
        if self._job is not None:
            self._job.cancel()
        else:
            super().reject()


class NewProjectDialog(_JobDialog):
    """Create a project."""

    def __init__(self, parent: QWidget | None = None) -> None:
        super().__init__("Create", parent)
        self.setWindowTitle("New project")
        self.setMinimumWidth(520)
        layout = QVBoxLayout(self)
        form = QFormLayout()
        self.name = QLineEdit(placeholderText="shop")
        self.folder = FieldWidget(Field("folder", "Folder", Kind.FOLDER), Choices())
        self.folder.value = str(Path.home())
        self.platform = QComboBox()
        for kind in sorted(provider_scaffolds(), key=lambda kind: kind != "none"):
            self.platform.addItem(_PLATFORMS.get(kind, kind), kind)
        self.airflow = QCheckBox("Write the file that gives Airflow the pipelines")
        form.addRow("Name *", self.name)
        form.addRow("", small_text("The name of the project, and of its folder."))
        form.addRow("Create it in", self.folder)
        form.addRow("Where the data lives", self.platform)
        form.addRow(
            "",
            small_text(
                "To learn Debussy, choose this machine: it needs no account. The next "
                "questions have answers that you can accept."
            ),
        )
        form.addRow("", self.airflow)
        layout.addLayout(form)
        self._add_footer(layout)

    def make_job(self) -> Job:
        name = self.name.text().strip()
        if not name:
            raise FormError("Fill in the name of the project")
        platform = self.platform.currentData()
        answers = {
            "platform": platform,
            "airflow": "yes" if self.airflow.isChecked() else "no",
        }
        folder = Path(str(self.folder.value)).expanduser() / name
        job = Job(jobs.CreateProject(folder, answers), None, {}, self)
        self.project = folder
        return job


class NewPipelineDialog(_JobDialog):
    """Choose a type of pipeline, and fill its form."""

    def __init__(
        self,
        project: Path,
        choices: Choices,
        connections: Connections,
        parent: QWidget | None = None,
    ) -> None:
        super().__init__("Create", parent)
        self._project = project
        self._choices = choices
        self._connections = connections
        self.forms = forms()
        self.setWindowTitle("New pipeline")
        self.resize(900, 600)
        layout = QVBoxLayout(self)
        split = QSplitter()
        split.addWidget(self._types())
        right = QWidget()
        column = QVBoxLayout(right)
        common = QFormLayout()
        self.name = QLineEdit(placeholderText="letters, digits, _, - and .")
        self.schedule = ScheduleEditor()
        today = dt.datetime.now(dt.UTC).date()
        self.start_date = _date_edit(today)
        common.addRow("Name *", self.name)
        common.addRow("Schedule", self.schedule)
        common.addRow("First day", self.start_date)
        common.addRow("", small_text("The day of the oldest data that it reads."))
        column.addLayout(common)
        self.pages = QStackedWidget()
        self._fields: list[tuple[Fields, Fields, Movements | None]] = [
            self._page(form) for form in self.forms
        ]
        column.addWidget(self.pages, stretch=1)
        split.addWidget(right)
        split.setStretchFactor(1, 1)
        split.setSizes([220, 680])
        layout.addWidget(split, stretch=1)
        self._add_footer(layout)
        self.types.currentItemChanged.connect(self._chosen)
        self.choose(self.forms[0].type)

    def _types(self) -> QTreeWidget:
        self.types = QTreeWidget()
        self.types.setHeaderHidden(True)
        self.types.setRootIsDecorated(False)
        groups: dict[str, QTreeWidgetItem] = {}
        for position, form in enumerate(self.forms):
            if form.group not in groups:
                group = QTreeWidgetItem(self.types, [form.group])
                group.setFlags(Qt.ItemFlag.ItemIsEnabled)
                font = group.font(0)
                font.setBold(True)
                group.setFont(0, font)
                groups[form.group] = group
            item = QTreeWidgetItem(groups[form.group], [form.title])
            item.setData(0, Qt.ItemDataRole.UserRole, position)
        self.types.expandAll()
        return self.types

    def _page(self, form: Form) -> tuple[Fields, Fields, Movements | None]:
        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setContentsMargins(0, 8, 0, 0)
        layout.addWidget(_wrapped(form.about))
        fields = Fields(form.fields, self._choices)
        shared = Fields(form.shared, self._choices)
        movements = Movements(form, self._choices) if form.movement else None
        for part in (fields, shared, movements):
            if part is not None:
                layout.addWidget(part)
        layout.addStretch()
        area = QScrollArea(widgetResizable=True)
        area.setFrameShape(QScrollArea.Shape.NoFrame)
        area.setWidget(page)
        self.pages.addWidget(area)
        return fields, shared, movements

    def _chosen(self, item: QTreeWidgetItem | None) -> None:
        position = item.data(0, Qt.ItemDataRole.UserRole) if item else None
        if position is not None:
            self.pages.setCurrentIndex(position)
            self.problem.say("")

    def choose(self, kind: str) -> None:
        """Show the form of the type ``kind``."""
        position = [form.type for form in self.forms].index(kind)
        found = self.types.findItems(
            self.forms[position].title,
            Qt.MatchFlag.MatchExactly | Qt.MatchFlag.MatchRecursive,
        )
        self.types.setCurrentItem(found[0])

    def part(self) -> tuple[Fields, Fields, Movements | None]:
        """The fields of the form that shows, the shared ones and the movements."""
        return self._fields[self.pages.currentIndex()]

    def make_job(self) -> Job:
        fields, shared, movements = self.part()
        given = read(
            self.forms[self.pages.currentIndex()],
            self.name.text(),
            self.schedule.value,
            _date(self.start_date),
            {**fields.values(), **shared.values()},
            movements.values() if movements else (),
        )
        operation = jobs.CreatePipeline(given)
        return Job(operation, self._project, self._connections.variables, self)

    @property
    def created(self) -> Path | None:
        """The file of the new pipeline."""
        found = self.result_of_job
        return found if isinstance(found, Path) else None

    def set_connection(self, name: str) -> bool:
        return bool(ConnectionDialog(self._connections, name, self).exec())


def _date_edit(date: dt.date) -> QDateEdit:
    editor = QDateEdit(QDate(date.year, date.month, date.day))
    editor.setCalendarPopup(True)
    editor.setDisplayFormat("yyyy-MM-dd")
    return editor


def _date(editor: QDateEdit) -> dt.date:
    date = editor.date()
    return dt.date(date.year(), date.month(), date.day())


class RunDialog(QDialog):
    """The day to run and, for an environment in a cloud, whether to leave it out."""

    def __init__(
        self, date: dt.date, in_cloud: bool, parent: QWidget | None = None
    ) -> None:
        super().__init__(parent)
        self.setWindowTitle("Run the pipeline")
        layout = QVBoxLayout(self)
        layout.addWidget(
            _wrapped("A run reads and writes the data of its day, from midnight UTC.")
        )
        form = QFormLayout()
        self._date = _date_edit(date)
        self._local = QCheckBox("With DuckDB and local folders, in place of the cloud")
        form.addRow("Day", self._date)
        if in_cloud:
            form.addRow("", self._local)
        layout.addLayout(form)
        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Cancel)
        buttons.addButton("Run", _ACCEPT)
        buttons.accepted.connect(self.accept)
        buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)

    @property
    def date(self) -> dt.date:
        return _date(self._date)

    @property
    def local(self) -> bool:
        return self._local.isChecked()
