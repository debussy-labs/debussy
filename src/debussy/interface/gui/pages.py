"""The pages of the window about the project: how to start, the environment and a file."""

from dataclasses import dataclass
from pathlib import Path

from PySide6.QtCore import QEvent, Qt, QUrl, Signal
from PySide6.QtGui import (
    QColor,
    QDesktopServices,
    QFontDatabase,
    QIcon,
    QPainter,
    QPixmap,
)
from PySide6.QtWidgets import (
    QFormLayout,
    QFrame,
    QGroupBox,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QPlainTextEdit,
    QPushButton,
    QScrollArea,
    QVBoxLayout,
    QWidget,
)

from debussy.application.environment import (
    SettingPath,
    change_environment,
    environment_settings,
)
from debussy.application.errors import USER_ERRORS, error_message
from debussy.interface.gui.widgets import Problem, small_text

_IMAGES = Path(__file__).parent / "images"
_GUIDE = "https://github.com/debussy-labs/debussy/blob/main/docs/gui.md"
_LOGO_SIZE = 120
#: What shows of a file, in characters: a log or a data file may be large.
_MOST_TEXT = 200_000

#: The sections of an environment, in words.
_SECTIONS = {
    (): ("General", ""),
    ("platform",): (
        "Platform",
        "The cloud that has the buckets. Without this section, the data is on this "
        "machine.",
    ),
    ("warehouse",): ("Warehouse", "The database that the pipelines load and query."),
    ("layers", "transient"): (
        "Transient layer",
        "Files that arrive from outside, until they are loaded.",
    ),
    ("layers", "raw"): ("Raw layer", "The data as the sources have it."),
    ("layers", "clean"): ("Clean layer", "The data after it is cleaned and modeled."),
    ("layers", "enhanced"): ("Enhanced layer", "Metrics and tables for analysis."),
    ("layers", "reverse_etl"): (
        "Reverse ETL layer",
        "The data on its way out, to databases and files.",
    ),
    ("engines", "spark"): ("Spark", "Where the Spark jobs run, and their files."),
}


def logo(size: int = _LOGO_SIZE) -> QPixmap:
    """The logo on white, since its lines are black and the theme may be dark."""
    drawing = QPixmap(str(_IMAGES / "logo.png")).scaledToHeight(
        size - size // 6, Qt.TransformationMode.SmoothTransformation
    )
    found = QPixmap(size, size)
    found.fill(Qt.GlobalColor.transparent)
    painter = QPainter(found)
    painter.setRenderHint(QPainter.RenderHint.Antialiasing)
    painter.setBrush(QColor("white"))
    painter.setPen(Qt.PenStyle.NoPen)
    painter.drawRoundedRect(found.rect(), size / 6, size / 6)
    painter.drawPixmap((size - drawing.width()) // 2, size // 6, drawing)
    painter.end()
    return found


def icon() -> QIcon:
    return QIcon(logo(256))


def _title(text: str, larger: int) -> QLabel:
    label = QLabel(text)
    font = label.font()
    font.setPointSize(font.pointSize() + larger)
    font.setBold(True)
    label.setFont(font)
    return label


class Link(QLabel):
    """A link that changes its color with the theme, which a label does not do."""

    def __init__(self, text: str) -> None:
        super().__init__(text)
        self.setOpenExternalLinks(True)

    def changeEvent(self, event) -> None:
        super().changeEvent(event)
        if event.type() is QEvent.Type.PaletteChange:
            text = self.text()
            self.clear()
            self.setText(text)


def _scrolled(page: QWidget) -> QScrollArea:
    area = QScrollArea(widgetResizable=True)
    area.setFrameShape(QScrollArea.Shape.NoFrame)
    area.setWidget(page)
    return area


@dataclass(frozen=True)
class Progress:
    """What the user did already, of the steps of the first page."""

    project: str = ""
    connections: tuple[str, ...] = ()
    pipelines: int = 0


@dataclass(frozen=True)
class _Step:
    title: str
    about: str
    #: The actions of the window that do it.
    actions: tuple[str, ...]


#: The action that creates a database to try Debussy with.
SAMPLE = "Sample database"

_STEPS = (
    _Step(
        "Create a project",
        "A project is a folder with the environment, which says where the data lives, "
        "and the pipelines. With no cloud, it all runs on this machine.",
        ("New project", "Open project"),
    ),
    _Step(
        "Set the connection to your database",
        "What Debussy reads or writes: a SQLite file, MySQL, PostgreSQL, SQL Server... "
        "It stays in memory, and no file gets the password. To try Debussy, use the "
        "sample one.",
        (SAMPLE, "Connections"),
    ),
    _Step(
        "Create a pipeline",
        "Start with one that brings data in from a database. Debussy reads its tables "
        "and asks which ones to copy. Others transform the data, or send it out.",
        ("New pipeline",),
    ),
    _Step(
        "Run it",
        "Choose the pipeline at the left, and “Run” at the top. The steps change color "
        "as they run, and the log says what happens.",
        (),
    ),
)


class HomePage(QWidget):
    """What Debussy is, and how to start. The steps that are done have a mark."""

    #: The name of the action of the window to do.
    asked = Signal(str)

    def __init__(self) -> None:
        super().__init__()
        page = QWidget()
        column = QVBoxLayout(page)
        column.setContentsMargins(32, 24, 32, 24)
        column.setSpacing(14)
        header = QHBoxLayout()
        picture = QLabel()
        picture.setPixmap(logo())
        header.addWidget(picture)
        words = QVBoxLayout()
        words.addStretch()
        words.addWidget(_title("Debussy", 14))
        words.addWidget(
            _plain("Move and transform data with pipelines, without writing code.")
        )
        words.addWidget(_link(_GUIDE, "How to use this app"))
        words.addStretch()
        header.addSpacing(16)
        header.addLayout(words, stretch=1)
        column.addLayout(header)
        self.buttons: dict[str, QPushButton] = {}
        self.marks: list[QLabel] = []
        self.notes: list[QLabel] = []
        for number, step in enumerate(_STEPS, start=1):
            column.addWidget(self._step(number, step))
        column.addStretch()
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addWidget(_scrolled(page))
        self.show_progress(Progress())

    def _step(self, number: int, step: _Step) -> QFrame:
        frame = QFrame()
        frame.setFrameShape(QFrame.Shape.StyledPanel)
        row = QHBoxLayout(frame)
        row.setContentsMargins(14, 10, 14, 10)
        mark = _title(str(number), 6)
        mark.setFixedWidth(34)
        row.addWidget(mark)
        words = QVBoxLayout()
        words.addWidget(_title(step.title, 1))
        words.addWidget(_plain(step.about))
        note = small_text()
        words.addWidget(note)
        row.addLayout(words, stretch=1)
        for name in step.actions:
            # The others open a window.
            button = QPushButton(name if name == SAMPLE else f"{name}...")
            button.clicked.connect(lambda _=False, name=name: self.asked.emit(name))
            row.addWidget(button)
            self.buttons[name] = button
        self.marks.append(mark)
        self.notes.append(note)
        return frame

    def show_progress(self, progress: Progress) -> None:
        connections = ", ".join(progress.connections)
        notes = (
            f"Open: {progress.project}" if progress.project else "",
            f"Set: {connections}" if connections else "",
            f"The project has {progress.pipelines}" if progress.pipelines else "",
            "",
        )
        for number, (mark, label, note) in enumerate(
            zip(self.marks, self.notes, notes, strict=True), start=1
        ):
            mark.setText("✓" if note else str(number))
            label.setText(note)
            label.setVisible(bool(note))

    def enable(self, enabled: dict[str, bool]) -> None:
        for name, button in self.buttons.items():
            button.setEnabled(enabled[name])


def _plain(text: str) -> QLabel:
    label = QLabel(text)
    label.setWordWrap(True)
    label.setTextFormat(Qt.TextFormat.PlainText)
    return label


def _link(address: str, text: str) -> QLabel:
    return Link(f'<a href="{address}">{text}</a>')


def _open_button(page: "FilePage | EnvironmentPage") -> QPushButton:
    """A button that opens the file of ``page`` in the app that the system has for it."""
    button = QPushButton("Open in an editor")
    button.setToolTip("Change the file in the app that your system has for it")
    button.clicked.connect(
        lambda: QDesktopServices.openUrl(QUrl.fromLocalFile(str(page.path)))
    )
    return button


class FilePage(QWidget):
    """The text of a file, to read."""

    def __init__(self) -> None:
        super().__init__()
        self.path = Path()
        self.title = _title("", 1)
        self.text = QPlainTextEdit(readOnly=True)
        self.text.setFont(QFontDatabase.systemFont(QFontDatabase.SystemFont.FixedFont))
        self.text.setLineWrapMode(QPlainTextEdit.LineWrapMode.NoWrap)
        header = QHBoxLayout()
        header.addWidget(self.title, stretch=1)
        header.addWidget(_open_button(self))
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


class EnvironmentPage(QWidget):
    """The environment as a form, which changes its values in the file."""

    #: The file has new values.
    saved = Signal()

    def __init__(self) -> None:
        super().__init__()
        self.path = Path()
        self.editors: dict[SettingPath, QLineEdit] = {}
        self._values: dict[SettingPath, str] = {}
        self._area = _scrolled(QWidget())
        self.problem = Problem()
        self.save_button = QPushButton("Save")
        self.undo_button = QPushButton("Undo the changes")
        self.save_button.clicked.connect(self.save)
        self.undo_button.clicked.connect(self._reload)
        header = QHBoxLayout()
        header.addWidget(_title("Environment", 4), stretch=1)
        header.addWidget(_open_button(self))
        footer = QHBoxLayout()
        footer.addWidget(self.problem, stretch=1)
        footer.addStretch()
        footer.addWidget(self.undo_button)
        footer.addWidget(self.save_button)
        layout = QVBoxLayout(self)
        layout.addLayout(header)
        layout.addWidget(
            _plain(
                "Where each layer of data lives, on which warehouse and on which cloud. "
                "Every pipeline of the project uses it."
            )
        )
        layout.addWidget(self._area, stretch=1)
        layout.addLayout(footer)

    def show_environment(self, path: Path) -> None:
        """Show the file, or what the user was changing in it."""
        if path == self.path and self.changes():
            return
        self.path = path
        self._reload()

    def _reload(self) -> None:
        self.editors = {}
        self._values = {}
        page = QWidget()
        column = QVBoxLayout(page)
        problem = ""
        try:
            settings = environment_settings(self.path)
        except USER_ERRORS as error:
            settings, problem = [], error_message(error)
        groups: dict[SettingPath, QFormLayout] = {}
        for setting in settings:
            *parents, key = setting.path
            where = tuple(parents)
            if where not in groups:
                groups[where] = self._group(column, where)
            editor = QLineEdit(setting.value)
            editor.textChanged.connect(self._changed)
            label = str(key).replace("_", " ").capitalize()
            groups[where].addRow(label, editor)
            about = setting.about
            if key == "type":  # the other values of the section depend on it
                editor.setReadOnly(True)
                editor.setEnabled(False)
                about = "To change it, create another project or edit the file."
            if about:
                groups[where].addRow("", small_text(about))
            self.editors[setting.path] = editor
            self._values[setting.path] = setting.value
        column.addStretch()
        self._area.setWidget(page)
        self._changed()
        self.problem.say(problem)

    @staticmethod
    def _group(column: QVBoxLayout, where: SettingPath) -> QFormLayout:
        name = " / ".join(str(part) for part in where)
        title, about = _SECTIONS.get(where, (name, ""))
        box = QGroupBox(title)
        form = QFormLayout(box)
        form.setFieldGrowthPolicy(QFormLayout.FieldGrowthPolicy.AllNonFixedFieldsGrow)
        if about:
            form.addRow(small_text(about))
        column.addWidget(box)
        return form

    def changes(self) -> dict[SettingPath, str]:
        """The values that the file does not have yet."""
        values = {
            where: editor.text().strip() for where, editor in self.editors.items()
        }
        return {
            where: value
            for where, value in values.items()
            if value != self._values[where]
        }

    def _changed(self, *_) -> None:
        changed = bool(self.changes())
        self.save_button.setEnabled(changed)
        self.undo_button.setEnabled(changed)
        self.problem.say("")

    def save(self) -> None:
        try:
            change_environment(self.path, self.changes())
        except (*USER_ERRORS, OSError) as error:
            self.problem.say(error_message(error))
            return
        self._reload()
        self.saved.emit()
