"""The environment of the project, as a form."""

from pathlib import Path

from PySide6.QtCore import Signal
from PySide6.QtWidgets import (
    QFormLayout,
    QGroupBox,
    QHBoxLayout,
    QLineEdit,
    QPushButton,
    QTabWidget,
    QVBoxLayout,
    QWidget,
)

from debussy.application.environment import (
    SettingPath,
    change_environment,
    environment_settings,
)
from debussy.application.errors import USER_ERRORS, error_message
from debussy.interface.gui.pages.files.opening import OpenButton
from debussy.interface.gui.pages.files.panel import TextPanel
from debussy.interface.gui.widgets import (
    Problem,
    plain_text,
    scrolled,
    small_text,
    title_label,
)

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


class EnvironmentPage(QWidget):
    """The environment as a form, which changes its values in the file."""

    #: The file has new values.
    saved = Signal()

    def __init__(self, text: TextPanel) -> None:
        super().__init__()
        self.path = Path()
        self.editors: dict[SettingPath, QLineEdit] = {}
        self._values: dict[SettingPath, str] = {}
        self._area = scrolled(QWidget())
        self.problem = Problem()
        self.save_button = QPushButton("Save")
        self.undo_button = QPushButton("Undo the changes")
        self.save_button.clicked.connect(self.save)
        self.undo_button.clicked.connect(self._reload)
        header = QHBoxLayout()
        header.addWidget(title_label("Environment", 4), stretch=1)
        header.addWidget(OpenButton(self))
        footer = QHBoxLayout()
        footer.addWidget(self.problem, stretch=1)
        footer.addStretch()
        footer.addWidget(self.undo_button)
        footer.addWidget(self.save_button)
        layout = QVBoxLayout(self)
        layout.addLayout(header)
        layout.addWidget(
            plain_text(
                "Where each layer of data lives, on which warehouse and on which cloud. "
                "Every pipeline of the project uses it."
            )
        )
        form = QWidget()
        form.setAutoFillBackground(True)  # a tab is white
        column = QVBoxLayout(form)
        column.addWidget(self._area, stretch=1)
        column.addLayout(footer)
        self.text = text
        self.text.saved.connect(self._text_saved)
        self.tabs = QTabWidget()
        self.tabs.addTab(form, "Form")
        self.tabs.addTab(self.text, "File")
        layout.addWidget(self.tabs, stretch=1)

    def show_environment(self, path: Path) -> None:
        """Show the file, or what the user was changing in it."""
        self.text.show_file(path)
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
        self.text.show_file(self.path)
        self.saved.emit()

    def _text_saved(self) -> None:
        self._reload()
        self.saved.emit()
