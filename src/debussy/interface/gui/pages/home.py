"""The first page: what Debussy is, and how to start."""

from dataclasses import dataclass
from pathlib import Path

from PySide6.QtCore import Qt, Signal
from PySide6.QtGui import QColor, QIcon, QPainter, QPixmap
from PySide6.QtWidgets import (
    QFrame,
    QHBoxLayout,
    QLabel,
    QPushButton,
    QVBoxLayout,
    QWidget,
)

from debussy.interface.gui.widgets import (
    Link,
    plain_text,
    scrolled,
    small_text,
    title_label,
)

_IMAGES = Path(__file__).parent / "images"
_GUIDE = "https://github.com/debussy-labs/debussy/blob/main/docs/gui.md"
_LOGO_SIZE = 120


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


@dataclass(frozen=True)
class Progress:
    """What the user did already, of the steps of the first page."""

    project: str = ""
    connections: tuple[str, ...] = ()
    pipelines: int = 0
    #: The last pipeline that ran and worked.
    ran: str = ""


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
        "Choose the pipeline at the left, and “Run” above its drawing. The steps "
        "change color as they run, and “Runs” keeps what each run did, and its log.",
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
        words.addWidget(title_label("Debussy", 14))
        words.addWidget(
            plain_text("Move and transform data with pipelines, without writing code.")
        )
        words.addWidget(Link(_GUIDE, "How to use this app"))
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
        layout.addWidget(scrolled(page))
        self.show_progress(Progress())

    def _step(self, number: int, step: _Step) -> QFrame:
        frame = QFrame()
        frame.setFrameShape(QFrame.Shape.StyledPanel)
        row = QHBoxLayout(frame)
        row.setContentsMargins(14, 10, 14, 10)
        mark = title_label(str(number), 6)
        mark.setFixedWidth(34)
        row.addWidget(mark)
        words = QVBoxLayout()
        words.addWidget(title_label(step.title, 1))
        words.addWidget(plain_text(step.about))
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
            f"It worked: {progress.ran}" if progress.ran else "",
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
