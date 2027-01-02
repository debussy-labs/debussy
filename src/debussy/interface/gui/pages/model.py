"""A diagram, and what the user chooses about it."""

from PySide6.QtWidgets import QCheckBox, QHBoxLayout, QVBoxLayout, QWidget

from debussy.application.modeling.diagram import Diagram
from debussy.interface.gui.drawing.tables import Tables
from debussy.interface.gui.widgets import small_text

#: With more tables, the diagram begins with only the keys, to be read with no zoom.
_MANY = 15


class DiagramPanel(QWidget):
    """Draws a diagram, with all the columns or only the ones of the keys."""

    def __init__(self) -> None:
        super().__init__()
        self.tables = Tables()
        self.only_keys = QCheckBox("Only the keys")
        self.only_keys.toggled.connect(self.tables.show_columns)
        self.note = small_text()
        self.header = QHBoxLayout()
        self.header.setContentsMargins(6, 4, 6, 0)
        self.header.addWidget(self.only_keys)
        self.header.addWidget(self.note, stretch=1)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addLayout(self.header)
        layout.addWidget(self.tables, stretch=1)
        self.show_text("")

    def show_text(self, text: str) -> None:
        """Say ``text`` in place of a diagram."""
        self.note.setText("")
        self.only_keys.setEnabled(False)
        self.tables.diagram = Diagram(())
        self.tables.show_text(text)

    def show_diagram(self, diagram: Diagram, without_lines: str = "") -> None:
        """Draw ``diagram``. ``without_lines`` is what it means that it has none."""
        if not diagram.tables:
            self.show_text("There is no table to draw")
            return
        self.only_keys.setEnabled(True)
        self.only_keys.blockSignals(True)
        self.only_keys.setChecked(len(diagram.tables) > _MANY)
        self.only_keys.blockSignals(False)
        self.tables.only_keys = self.only_keys.isChecked()
        self.tables.draw(diagram)
        words = [] if diagram.relations else [without_lines]
        if diagram.left_out:
            words.append(
                f"{diagram.left_out} more tables are not here: find some by their name"
            )
        self.note.setText(". ".join(filter(None, words)))
