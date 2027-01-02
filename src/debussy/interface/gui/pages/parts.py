"""The forms of the tables of a model, one for each role."""

from collections.abc import Callable, Sequence

from PySide6.QtCore import Signal
from PySide6.QtWidgets import (
    QComboBox,
    QFormLayout,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QListWidget,
    QPushButton,
    QVBoxLayout,
    QWidget,
)

from debussy.application.errors import USER_ERRORS, error_message
from debussy.application.modeling.changes import (
    SECTIONS,
    ordered_links,
    remove,
    set_hub,
    set_item,
)
from debussy.application.modeling.diagram import Role
from debussy.application.modeling.draft import Draft
from debussy.interface.gui.pages.columns import ModelColumns, SourceColumns
from debussy.interface.gui.widgets import (
    Problem,
    check_list,
    checked_names,
    small_text,
    title_label,
)

#: A list shows from two to this many rows.
_MOST_ROWS = 6
_ROW = 18
_NO_TIME = "none"

_ABOUT = {
    Role.HUB: "A business key, with its values from every source that has it.",
    Role.LINK: "Keys that relate, from a source that has them.",
    Role.SATELLITE: "What a source says about a key or a link, with its history.",
    Role.REFERENCE: "Codes and their descriptions, as they are now.",
    Role.DIMENSION: "What the reports group by, as it is now.",
    Role.FACT: "What the reports add up, and the dimensions that it has.",
    None: "A table that the model reads.",
}


class PartForm(QWidget):
    """What declares a table of the model, or a source when ``role`` is None.

    With no name it is a new one. The draft changes only when the user applies the form,
    and never to a model that is wrong.
    """

    #: The new draft, the name of the table, and what went out with it.
    applied = Signal(object, str, list)
    closed = Signal()

    def __init__(self, draft: Draft, role: Role | None, name: str = "") -> None:
        super().__init__()
        self._draft = draft
        self._role = role
        self._old = name
        self._item = self._read()
        #: Each one reads its widget, and gives the value of a key.
        self._fields: dict[str, Callable[[], object]] = {}
        self.choices: dict[str, QComboBox] = {}
        self.lists: dict[str, QListWidget] = {}
        title = f"{role or 'Source'}: {name}" if name else f"New {role or 'source'}"
        layout = self._column = QVBoxLayout(self)
        layout.addWidget(title_label(title, 2))
        about = small_text(_ABOUT[role])
        about.setWordWrap(True)
        layout.addWidget(about)
        self._page = QWidget()
        layout.addWidget(self._page)
        self.problem = Problem()
        layout.addWidget(self.problem)
        buttons = QHBoxLayout()
        self.apply_button = QPushButton("Apply" if name else "Add")
        self.apply_button.clicked.connect(self.apply)
        buttons.addWidget(self.apply_button)
        if name:
            self.remove_button = QPushButton("Remove")
            self.remove_button.clicked.connect(self._remove)
            buttons.addWidget(self.remove_button)
        self.close_button = QPushButton("Close")
        self.close_button.clicked.connect(lambda _=False: self.closed.emit())
        buttons.addWidget(self.close_button)
        buttons.addStretch()
        layout.addLayout(buttons)
        layout.addStretch()
        self._build(name)

    # -- the values --------------------------------------------------------
    @property
    def _section(self) -> str:
        return SECTIONS[self._role] if self._role else "sources"

    def _read(self) -> dict:
        if self._role is Role.HUB:
            found = self._draft.section("sources").items()
            keys = {table: source.get("keys") or {} for table, source in found}
            return {t: of[self._old] for t, of in keys.items() if self._old in of}
        return dict(self._draft.section(self._section).get(self._old, {}))

    def _sources(self) -> dict[str, dict]:
        return self._draft.section("sources")

    def _columns_of(self, source: str) -> Sequence[str]:
        if self._draft.is_vault:
            return self._draft.columns_of(source)
        return self._draft.columns_of(self._sources().get(source, {}).get("table", ""))

    # -- the widgets -------------------------------------------------------
    def _build(self, name: str) -> None:
        """Make the widgets of ``self._item``, in place of the ones that there are."""
        self._fields = {}
        page = QWidget()
        self._form = QFormLayout(page)
        self._form.setContentsMargins(0, 6, 0, 6)
        self._form.setRowWrapPolicy(QFormLayout.RowWrapPolicy.WrapAllRows)
        if self._role is None and self._draft.is_vault:
            # The name of a source is the one of its table.
            names = [t for t in self._draft.raw if t not in self._sources()]
            self.name = self._combo([name] if name else names, name, free=not name)
        else:
            self.name = QLineEdit(name)
        self._form.addRow("Table" if self._role is None else "Name", self.name)
        if self._role is None:
            self._source_fields()
        else:
            {
                Role.HUB: self._hub_fields,
                Role.LINK: self._link_fields,
                Role.SATELLITE: self._satellite_fields,
                Role.REFERENCE: self._reference_fields,
                Role.DIMENSION: self._star_fields,
                Role.FACT: self._star_fields,
            }[self._role]()
        self._column.replaceWidget(self._page, page)
        self._page.deleteLater()
        self._page = page

    def _again(self, **changes) -> None:
        """Make the widgets again, since what they offer depends on ``changes``."""
        name = self._name()
        self._item = {**self._item, **changes}
        self._build(name)

    def _name(self) -> str:
        editor = self.name
        text = editor.currentText() if isinstance(editor, QComboBox) else editor.text()
        return text.strip()

    @staticmethod
    def _combo(names: Sequence[str], chosen: str, free: bool = False) -> QComboBox:
        editor = QComboBox(editable=free)
        editor.addItems(list(names))
        if free:
            editor.setCurrentText(chosen)
        elif chosen in names:
            editor.setCurrentIndex(list(names).index(chosen))
        return editor

    def _choice(
        self, key: str, label: str, names: Sequence[str], free: bool = False
    ) -> QComboBox:
        """One of ``names``, or also what the user writes when it is ``free``."""
        editor = self.choices[key] = self._combo(
            names, str(self._item.get(key) or ""), free
        )
        self._form.addRow(label, editor)
        self._fields[key] = lambda: editor.currentText().strip()
        return editor

    def _checks(self, key: str, label: str, names: Sequence[str]) -> QListWidget:
        """Some of ``names``, the ones of the model first and in its order."""
        chosen = [name for name in self._item.get(key) or () if name in names]
        editor = self.lists[key] = check_list(chosen, checked=True)
        for row, name in enumerate(n for n in names if n not in chosen):
            other = check_list([name], checked=False).takeItem(0)
            editor.insertItem(len(chosen) + row, other)
        rows = min(max(len(names), 2), _MOST_ROWS)
        editor.setFixedHeight(rows * max(editor.sizeHintForRow(0), _ROW) + 6)
        self._form.addRow(label, editor)
        self._fields[key] = lambda: checked_names(editor)
        return editor

    def _from(self, label: str = "From the source") -> str:
        """The source of the table, whose columns the rest of the form offers."""
        names = list(self._sources())
        if self._item.get("from") not in names and names:
            self._item["from"] = names[0]
        editor = self._choice("from", label, names)
        editor.textActivated.connect(lambda name: self._again(**{"from": name}))
        return editor.currentText()

    def _source_columns(self, source: str, label: str) -> None:
        codes = [
            name
            for name in self._draft.section("reference_tables")
            if name != self._old
        ]
        columns = self._item.get("columns") or []
        known = self._columns_of(source)
        if known and self._moved:  # the columns that the other source has too
            pairs = columns if isinstance(columns, dict) else {c: c for c in columns}
            columns = {new: old for new, old in pairs.items() if old in known}
        references = self._item.get("references") or {}
        editor = self.columns = SourceColumns(known, columns, references, codes)
        self._form.addRow(label, editor)
        self._fields["columns"] = editor.columns
        self._fields["references"] = editor.references

    @property
    def _moved(self) -> bool:
        """Whether the user chose another source than the one of the model."""
        return self._item.get("from") != self._read().get("from")

    # -- each role ---------------------------------------------------------
    def _source_fields(self) -> None:
        table = self._name()
        if not self._draft.is_vault:
            self.table = self._choice(
                "table", "The table, or dataset.table", list(self._draft.raw), free=True
            )
            self.table.textActivated.connect(lambda name: self._again(table=name))
            table = self.table.currentText()
            columns = self._draft.columns_of(table)
            self._choice("key", "Its key", columns, free=True)
            self._references(columns)
        elif isinstance(self.name, QComboBox):
            self.name.textActivated.connect(lambda _: self._again())
        columns = self._draft.columns_of(table)
        default = self._draft.values.get("updated_at")
        offered = f"as the others: {default}" if default else ""
        editor = self._combo(
            [offered, _NO_TIME, *columns] if default else ["", *columns],
            self._time(offered),
            free=True,
        )
        self._form.addRow("The time of each version of a row", editor)
        self.time, self._offered = editor, offered

    def _time(self, offered: str) -> str:
        if "updated_at" not in self._item:
            return offered
        return self._item["updated_at"] or _NO_TIME

    def _references(self, columns: Sequence[str]) -> None:
        """The source that each foreign key names."""
        found = self._item.get("references") or {}
        names = [name for name in self._sources() if name != self._old]
        editors = self.references = self._grid(
            list(dict.fromkeys([*found, *columns])), names, found, "Its foreign keys"
        )
        self._fields["references"] = lambda: {
            column: editor.currentText()
            for column, editor in editors.items()
            if editor.currentText()
        }

    def _grid(
        self,
        names: Sequence[str],
        offered,
        chosen: dict,
        label: str,
        free: bool = False,
    ) -> dict[str, QComboBox]:
        """A choice for each of ``names``. ``offered`` may depend on the name."""
        grid = QWidget()
        rows = QFormLayout(grid)
        rows.setContentsMargins(10, 0, 0, 0)
        editors = {}
        for name in names:
            choices = offered(name) if callable(offered) else offered
            editor = self._combo(["", *choices], chosen.get(name, ""), free)
            editors[name] = editor
            rows.addRow(name, editor)
        self._form.addRow(QLabel(label))
        self._form.addRow(grid)
        return editors

    def _hub_fields(self) -> None:
        self.sources = self._grid(
            list(self._sources()),
            self._columns_of,
            self._item,
            "Its column in each source",
            free=True,
        )

    def _link_fields(self) -> None:
        source = self._from()
        keys = list(self._sources().get(source, {}).get("keys") or {})
        self._checks("keys", "Its keys", keys)
        self._checks("driving", "The keys that have one of the others at a time", keys)

    def _satellite_fields(self) -> None:
        source = self._from()
        keys = list(self._sources().get(source, {}).get("keys") or {})
        links = [
            name
            for name, link in self._draft.section("links").items()
            if set(link["keys"]) <= set(keys)
        ]
        names = [*keys, *(f"link {name}" for name in links)]
        link = self._item.get("link")
        chosen = f"link {link}" if link else str(self._item.get("key") or "")
        editor = self.of = self._combo(names, chosen)
        self._form.addRow("Describes", editor)

        def value(of_link: bool) -> str:
            is_link = editor.currentIndex() >= len(keys)
            text = editor.currentText()
            if is_link is not of_link:
                return ""
            return text.removeprefix("link ") if is_link else text

        self._fields["key"] = lambda: value(of_link=False)
        self._fields["link"] = lambda: value(of_link=True)
        self._source_columns(source, "Its columns")

    def _reference_fields(self) -> None:
        source = self._from()
        self._choice(
            "key", "The column of the code", self._columns_of(source), free=True
        )
        self._source_columns(source, "Its descriptions")

    def _star_fields(self) -> None:
        vault = self._draft.vault if self._draft.over_vault else None
        if vault:
            tables = {name: tuple(s.columns) for name, s in vault.satellites.items()}
            for name, code in vault.reference_tables.items():
                tables[name] = (code.key, *code.columns)
            key = self._choice("key", "A row for each", list(vault.hubs))
            links = [name for name, link in vault.links.items() if link.driving]
            through = self._checks("through", "Through the links", links)
            self._fields["through"] = lambda: ordered_links(
                vault, key.currentText(), checked_names(through)
            )
        else:
            tables = {name: self._columns_of(name) for name in self._sources()}
            self._from("A row for each one of")
        if self._role is Role.FACT:
            self._checks(
                "dimensions", "Dimensions", list(self._draft.section("dimensions"))
            )
            if vault:
                self._checks(
                    "keys",
                    "Degenerate dimensions: their key, and no table",
                    list(vault.hubs),
                )
            where = self.where = QLineEdit(str(self._item.get("where") or ""))
            where.setPlaceholderText("orders.status <> 'cancelled'")
            self._form.addRow("Only the rows where", where)
            self._fields["where"] = lambda: where.text().strip()
        editor = self.columns = ModelColumns(self._item.get("columns"), tables)
        self._form.addRow("Its columns", editor)
        self._fields["columns"] = editor.columns

    # -- what the user asks ------------------------------------------------
    def _values(self) -> dict:
        """The item as the form has it, with the keys in the order of the model."""
        values = {key: read() for key, read in self._fields.items()}
        found = {key: values.pop(key) for key in self._item if key in values} | values
        if self._role is None:
            if self._draft.is_vault and self._item.get("keys"):
                found["keys"] = self._item["keys"]
            time = self.time.currentText().strip()
            if time != self._offered:
                found["updated_at"] = None if time == _NO_TIME else time
        return found

    def apply(self) -> None:
        name = self._name()
        try:
            if self._role is Role.HUB:
                columns = {
                    table: editor.currentText().strip()
                    for table, editor in self.sources.items()
                    if editor.currentText().strip()
                }
                draft = set_hub(self._draft, name, columns, self._old)
            else:
                draft = set_item(
                    self._draft, self._section, name, self._values(), self._old
                )
        except USER_ERRORS as error:
            self.problem.say(error_message(error))
            return
        self.applied.emit(draft, name, [])

    def _remove(self) -> None:
        try:
            draft, gone = remove(self._draft, self._role, self._old)
        except USER_ERRORS as error:
            self.problem.say(error_message(error))
            return
        self.applied.emit(draft, "", gone)
