"""The model of a pipeline: its diagram, and the forms that change it."""

from pathlib import Path

from PySide6.QtCore import Qt, Signal
from PySide6.QtGui import QKeySequence, QShortcut
from PySide6.QtWidgets import (
    QListWidget,
    QMenu,
    QPushButton,
    QSplitter,
    QToolButton,
    QVBoxLayout,
    QWidget,
)

from debussy.application.errors import USER_ERRORS, error_message
from debussy.application.modeling.changes import PREFIXES, relate
from debussy.application.modeling.diagram import Role
from debussy.application.modeling.draft import Draft
from debussy.interface.gui.pages.model import DiagramPanel
from debussy.interface.gui.pages.parts import PartForm
from debussy.interface.gui.widgets import Problem, plain_text, scrolled, title_label

_VAULT = (Role.HUB, Role.LINK, Role.SATELLITE, Role.REFERENCE)
_STAR = (Role.DIMENSION, Role.FACT)
_SOURCE = "Source"
_HELP = (
    "Choose a table of the diagram to change it, or add another one.\n\n"
    "To relate two tables, draw a line from the dot of one to the other."
)


class ModelPage(QWidget):
    """Draws a model, and changes it. The file changes only when the user saves."""

    #: The file has the changes.
    saved = Signal()

    def __init__(self) -> None:
        super().__init__()
        #: The drafts of each pipeline, the last one at the end, and the ones undone.
        self._done: dict[Path, list[Draft]] = {}
        self._undone: dict[Path, list[Draft]] = {}
        self._path = Path()
        self.panel = DiagramPanel()
        self.panel.tables.can_relate = True
        self.panel.tables.selected.connect(self._chosen)
        self.panel.tables.related.connect(self._relate)
        self.add_button = QToolButton()
        self.add_button.setText("Add")
        self.add_button.setPopupMode(QToolButton.ToolButtonPopupMode.InstantPopup)
        self.undo_button = QPushButton("Undo")
        self.redo_button = QPushButton("Redo")
        self.save_button = QPushButton("Save")
        header = self.panel.header
        header.addWidget(self.add_button)
        for button, slot, keys in (
            (self.undo_button, self.undo, QKeySequence.StandardKey.Undo),
            (self.redo_button, self.redo, QKeySequence.StandardKey.Redo),
            (self.save_button, self.save, QKeySequence.StandardKey.Save),
        ):
            button.clicked.connect(lambda _=False, slot=slot: slot())
            shortcut = QShortcut(QKeySequence(keys), self, slot)
            shortcut.setContext(Qt.ShortcutContext.WidgetWithChildrenShortcut)
            header.addWidget(button)
        side = QWidget()
        column = QVBoxLayout(side)
        column.setContentsMargins(6, 6, 6, 6)
        self.problem = Problem()
        column.addWidget(self.problem)
        self._area = scrolled(QWidget())
        self._area.viewport().setAutoFillBackground(False)
        column.addWidget(self._area, stretch=1)
        split = QSplitter()
        split.addWidget(self.panel)
        split.addWidget(side)
        split.setStretchFactor(0, 1)
        split.setSizes([620, 330])
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addWidget(split)
        self.form: PartForm | None = None

    # -- the drafts --------------------------------------------------------
    @property
    def draft(self) -> Draft:
        return self._done[self._path][-1]

    def unsaved(self) -> list[Path]:
        """The pipelines whose changes are not in their files."""
        return [path for path, done in self._done.items() if done[-1].is_changed]

    def show_draft(self, draft: Draft) -> None:
        """Show the model of a file, or what the user was changing in it."""
        is_other = draft.path != self._path
        self._path = draft.path
        done = self._done.get(draft.path)
        if done and done[-1].saved == draft.saved:
            self._go_on_from(draft)
        else:  # the changes were over a text that the file does not have anymore
            self._done[draft.path], self._undone[draft.path] = [draft], []
        self._fill_menu()
        self._draw(is_new=is_other)

    def _go_on_from(self, draft: Draft) -> None:
        """Keep the changes, and the undone ones, over the file as ``draft`` has it."""
        for drafts in (self._done, self._undone):
            drafts[self._path] = [one.over(draft) for one in drafts[self._path]]

    def _fill_menu(self) -> None:
        menu = QMenu(self)
        for role in _VAULT if self.draft.is_vault else _STAR:
            menu.addAction(str(role), lambda role=role: self.new(role))
        if not self.draft.over_vault:
            menu.addAction(_SOURCE, lambda: self.new(None))
        self.add_button.setMenu(menu)

    def _draw(self, is_new: bool = False, chosen: str | None = None) -> None:
        """Draw the last draft, and show the form of the table ``chosen``."""
        tables, draft = self.panel.tables, self.draft
        if is_new or not (tables.diagram.tables and draft.diagram.tables):
            self.panel.show_diagram(draft.diagram)
            chosen = ""
        else:
            places = tables.places()
            tables.draw(draft.diagram, places if tables.is_arranged else {})
        self.undo_button.setEnabled(len(self._done[self._path]) > 1)
        self.redo_button.setEnabled(bool(self._undone[self._path]))
        self.save_button.setEnabled(draft.is_changed)
        self.problem.say("")
        if chosen is not None:
            tables.choose(chosen)
        self._chosen(tables.chosen)

    def _change(self, draft: Draft, chosen: str) -> None:
        if draft.text != self.draft.text:
            self._done[self._path].append(draft)
            self._undone[self._path].clear()
        self._draw(chosen=chosen)

    def undo(self) -> None:
        done = self._done[self._path]
        if len(done) > 1:
            self._undone[self._path].append(done.pop())
            self._draw()

    def redo(self) -> None:
        if undone := self._undone[self._path]:
            self._done[self._path].append(undone.pop())
            self._draw()

    def save(self) -> None:
        if not self.draft.is_changed:
            return
        try:
            draft = self.draft.save()
        except (*USER_ERRORS, OSError) as error:
            self.problem.say(error_message(error))
            return
        self._go_on_from(draft)
        self._draw()
        self.saved.emit()

    # -- the forms ---------------------------------------------------------
    def _chosen(self, name: str) -> None:
        """Show the form of the table that is chosen in the diagram."""
        role = next((t.role for t in self.draft.diagram.tables if t.name == name), None)
        if role is None:
            self._show_sources()
        else:
            self._show_form(role, name.partition("_")[2])

    def new(self, role: Role | None) -> None:
        """Show the form of a table that the model does not have yet."""
        self.panel.tables.choose("")
        self._show_form(role, "")

    def _show_form(self, role: Role | None, name: str) -> None:
        self.problem.say("")
        self.form = PartForm(self.draft, role, name)
        self.form.applied.connect(
            lambda draft, name, gone: self._applied(draft, role, name, gone)
        )
        self.form.closed.connect(self._close_form)
        self._show(self.form)

    def _close_form(self) -> None:
        self.panel.tables.choose("")
        self._show_sources()

    def _show(self, page: QWidget) -> None:
        # The one before may be in the middle of a click: it goes when that ends.
        self._area.takeWidget().deleteLater()
        self._area.setWidget(page)
        page.setAutoFillBackground(False)

    def _applied(self, draft: Draft, role: Role | None, name: str, gone: list) -> None:
        self._change(draft, f"{PREFIXES[role]}{name}" if role and name else "")
        if gone:
            self.problem.say(f"Also removed: {', '.join(gone)}. Undo brings them back.")

    def _show_sources(self) -> None:
        """What to do, and the sources, which are not in the diagram."""
        self.form = None
        page = QWidget()
        column = QVBoxLayout(page)
        column.setContentsMargins(0, 0, 0, 0)
        column.addWidget(plain_text(_HELP))
        self.sources = QListWidget()
        if not self.draft.over_vault:
            column.addSpacing(8)
            column.addWidget(title_label("Sources", 2))
            self.sources.addItems(list(self.draft.section("sources")))
            self.sources.itemClicked.connect(
                lambda item: self._show_form(None, item.text())
            )
            column.addWidget(self.sources, stretch=1)
        else:
            column.addStretch()
        self._show(page)

    def _relate(self, start: str, end: str) -> None:
        try:
            draft, chosen = relate(self.draft, start, end)
        except USER_ERRORS as error:
            self.problem.say(error_message(error))
            return
        self._change(draft, chosen)
