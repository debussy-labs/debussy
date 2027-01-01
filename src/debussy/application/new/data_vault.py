"""A new ``data_vault``, from the keys of the sources of one or more ingestions.

A primary key gives a hub, with a satellite for the other columns, and a foreign key gives
a link. A table whose key is made only of foreign keys gives a link of many to many.
"""

import re

import yaml

from debussy.application.errors import ApplicationError
from debussy.application.new.keys import (
    KeyedTable,
    definition_lines,
    flow,
    read_tables,
    refuse_movements,
    updated_at_lines,
)
from debussy.application.new.pipeline import PIPELINE_FILE, Request
from debussy.pipeline.data_transformation.modeling.vault import ADDED, DataVault

_KEY_NAME = re.compile(r"[a-z_][a-z0-9_]*")


def write(request: Request) -> dict[str, str]:
    """The files of the pipeline."""
    refuse_movements(request)
    tables = read_tables(request)
    text = _Proposal(request, tables).composition()
    try:
        # The columns are from the definitions themselves: there is nothing to check.
        model = {**yaml.safe_load(text), "table_definitions": None}
        DataVault.load(model, request.pipelines)
    except ValueError as error:
        raise ApplicationError(
            f"No data vault comes from these tables: {error}"
        ) from None
    request.dialog.tell(
        "The pipelines do not wait for each other: schedule this one for after the "
        "ingestions end.",
    )
    return {PIPELINE_FILE: text}


class _Proposal:
    """The model that the keys of ``tables`` say."""

    def __init__(self, request: Request, tables: list[KeyedTable]):
        self.request = request
        self.tables = tables
        #: Each table -> the name of its business key.
        self.key_of = self._key_names()
        self.updated_at, self.updated_at_lines = updated_at_lines(tables)

    def _key_names(self) -> dict[str, str]:
        """The business key of each table.

        The same name in two ingestions is one key: the user says which, when there are
        two, since only they know if a client of one is a customer of the other.
        """
        several = len({table.raw.begins for table in self.tables}) > 1
        return {
            table.name: self._ask_name(table) if several else table.thing
            for table in self.tables
            if table.key
        }

    def _ask_name(self, table: KeyedTable) -> str:
        text = shown = (
            f"{table.name}: the name of what {table.key} is of, the same in every system "
            "that has it"
        )
        while True:
            answer = self.request.dialog.answer(shown, table.thing)
            if _KEY_NAME.fullmatch(answer):
                return answer
            shown = f"{answer!r} must be a name in lower case. {text}"

    # -- the sections ------------------------------------------------------
    def keys(self, table: KeyedTable) -> dict[str, str]:
        """The business keys that ``table`` has -> their columns."""
        keys = {}
        if table.key and table.name in self.key_of:
            keys[self.key_of[table.name]] = table.key
        for column, target in table.references.items():
            if target in self.key_of:
                keys.setdefault(self.key_of[target], column)
        return keys

    def _sources(self) -> list[str]:
        lines = []
        for table in self.tables:
            item: dict = {"keys": self.keys(table)} if self.keys(table) else {}
            if self.updated_at and table.changed != self.updated_at:
                item["updated_at"] = table.changed
            lines += [f"  {line}" for line in table.todo]
            lines += [f"  # TODO: {line}" for line in self._left_out(table)]
            lines.append(f"  {flow(table.raw.table)}: {flow(item)}")
        return lines

    def _left_out(self, table: KeyedTable) -> list[str]:
        """What the model does not have of the keys of ``table``."""
        used = self.keys(table).values()
        notes = [
            f"{column} also names {target}, and a table has each key once."
            for column, target in table.references.items()
            if column not in used and target in self.key_of
        ]
        if table.key is None and not self._is_link(table):
            notes.append("it has no key of one column, so the vault leaves it out.")
        return notes

    def _is_link(self, table: KeyedTable) -> bool:
        """Whether its key is made of the keys of other tables, two or more."""
        primary = table.keys.primary
        keys = self.keys(table)
        return len(primary) > 1 and set(primary) <= set(keys.values())

    def links(self) -> dict[str, dict]:
        links = {}
        for table in self.tables:
            keys = self.keys(table)
            if self._is_link(table):
                names = [key for key, at in keys.items() if at in table.keys.primary]
                name = self._free(table.singular, table, links)
                links[name] = {"from": table.raw.table, "keys": names}
            elif table.key:
                own, *others = keys
                for other in others:
                    name = self._free(f"{own}_{other}", table, links)
                    links[name] = {
                        "from": table.raw.table,
                        "keys": [own, other],
                        "driving": [own],
                    }
        return links

    def satellites(self, links: dict[str, dict]) -> dict[str, dict]:
        satellites: dict[str, dict] = {}
        link_of = {
            item["from"]: name for name, item in links.items() if "driving" not in item
        }
        for table in self.tables:
            columns = self._columns(table)
            if not columns or not (table.key or table.raw.table in link_of):
                continue
            of = (
                {"key": self.key_of[table.name]}
                if table.key
                else {"link": link_of[table.raw.table]}
            )
            name = self._free(of.get("key") or table.singular, table, satellites)
            satellites[name] = {"from": table.raw.table, **of, "columns": columns}
        return satellites

    def _columns(self, table: KeyedTable) -> list[str] | dict[str, str]:
        taken = {*ADDED, *(f"{key}_id" for key in self.keys(table))}
        # A second foreign key to a table is not a key of the vault: it is kept here.
        used = self.keys(table).values()
        more = [column for column in table.references if column not in used]
        columns = [*table.attributes, *more]
        if not any(column.lower() in taken for column in columns):
            return columns
        return {
            f"source_{column}" if column.lower() in taken else column: column
            for column in columns
        }

    @staticmethod
    def _free(name: str, table: KeyedTable, taken: dict) -> str:
        """``name``, or one with the source's when another table has it."""
        return f"{name}_{table.raw.begins}".lower() if name in taken else name

    def composition(self) -> str:
        links = self.links()
        lines = [
            "# A data vault written by `debussy new pipeline` from the keys of the source.",
            "# Review it: it is yours to change. Debussy writes the SQL of its tables:",
            "# debussy plan <this file> --format sql.",
            "# Every key: https://github.com/debussy-labs/debussy/blob/main/docs/local.md"
            "#data-vaults",
            f"composition_type: {self.request.type}",
            f"name: {self.request.name}",
            *self.request.header(("type:transformation",), "Data vault"),
            *self.updated_at_lines,
            *definition_lines(self.request, self.tables),
            "# The raw tables, and the business keys of each one. Each key gives a hub, with",
            "# its values from every table that has it: they must mean the same in all.",
            "sources:",
            *self._sources(),
        ]
        if links:
            lines += [
                "# How the keys relate. The driving key has one of the others at a time.",
                "links:",
                *(f"  {name}: {flow(item)}" for name, item in links.items()),
            ]
        if satellites := self.satellites(links):
            lines += [
                "# What each source says about a key, with its history.",
                "satellites:",
                *(f"  {name}: {flow(item)}" for name, item in satellites.items()),
            ]
        return "\n".join(lines) + "\n"
