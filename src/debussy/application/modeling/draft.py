"""A model that the user changes, before it is saved to its YAML file.

Each change gives another draft, with the new text of the file, so the last ones can come
back. A change that the model cannot have is refused.
"""

import os
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from functools import cached_property
from os.path import relpath
from pathlib import Path

import yaml

from debussy.application.environment import pipeline_environment_file
from debussy.application.errors import USER_ERRORS, ApplicationError
from debussy.application.modeling.diagram import MODELS, Diagram, model_diagram
from debussy.application.modeling.text import change_yaml
from debussy.application.new.project import PIPELINES_FOLDER
from debussy.application.new.sql_transformation import ingestions_in, read_raw_tables
from debussy.application.schema import DEFINITIONS_FOLDER
from debussy.core.config.loading import PIPELINE_FOLDER_VARIABLE, composition_type_of
from debussy.core.contracts.table import Table
from debussy.pipeline.data_transformation.modeling import star, vault
from debussy.pipeline.data_transformation.modeling.star_sql import StarOverVault
from debussy.pipeline.data_transformation.modeling.vault_sql import VaultSql

Values = dict[str, object]


@dataclass(frozen=True)
class RawColumns:
    """A raw table that an ingestion of the project writes."""

    columns: tuple[str, ...]
    #: The folder of its definition, and how its name begins when the name of the file is
    #: without it. None when it is not where ``debussy schema`` writes it.
    definitions: Path | None = None
    begins: str = ""


@dataclass(frozen=True)
class Draft:
    """The model of the pipeline ``path``, as ``text`` declares it."""

    path: Path
    kind: str
    text: str
    environment_file: Path
    #: The text of the file when it was read or saved.
    saved: str
    #: The raw tables of the ingestions of the project.
    raw: Mapping[str, RawColumns] = field(default_factory=dict)

    @property
    def is_changed(self) -> bool:
        return self.text != self.saved

    @property
    def is_vault(self) -> bool:
        return self.kind == "data_vault"

    @cached_property
    def values(self) -> Values:
        """The keys of the YAML that declare the model."""
        keys = vault.KEYS if self.is_vault else star.KEYS
        found = yaml.safe_load(self.text)
        return {key: found[key] for key in keys if key in found}

    @property
    def over_vault(self) -> bool:
        """Whether it is a dimensional model that reads a data vault."""
        return not self.is_vault and not self.values.get("sources")

    def section(self, name: str) -> dict[str, dict]:
        """The items of a section, such as ``links``."""
        found = self.values.get(name)
        if not isinstance(found, dict):
            return {}
        return {key: value or {} for key, value in found.items()}

    @cached_property
    def _model(self):
        """The model. An error says what is wrong with it."""
        with _kept_variables():
            os.environ[PIPELINE_FOLDER_VARIABLE] = str(self.path.resolve().parent)
            try:
                model = MODELS[self.kind].read_model(
                    self.path, self.environment_file, self.text
                )
                model.tables()  # the joins are found here
            except USER_ERRORS as error:
                # The name of the file is the one that is open.
                text = str(error).removeprefix(f"{self.path}: ")
                raise ApplicationError(text) from None
        return model

    @property
    def diagram(self) -> Diagram:
        return model_diagram(self._model)

    @property
    def vault(self) -> vault.DataVault | None:
        """The data vault that it is, or that it reads."""
        model = self._model
        return model.vault if isinstance(model, VaultSql | StarOverVault) else None

    def columns_of(self, table: str) -> tuple[str, ...]:
        """The columns of a raw table, as far as the project knows them."""
        name = table.rpartition(".")[2]
        return self.raw[name].columns if name in self.raw else ()

    def changed(self, changes: Mapping[str, object]) -> "Draft":
        """The draft with other values of its keys, when the model can have them."""
        draft = replace(self, text=change_yaml(self.text, changes))
        _ = draft._model
        return draft

    def over(self, read: "Draft") -> "Draft":
        """The same text, over the file and the project as ``read`` has them."""
        return replace(read, text=self.text)

    def save(self) -> "Draft":
        """Write the text to the file, unless another program changed it."""
        if _read(self.path) != self.saved:
            raise ApplicationError(
                f"{self.path.name} was changed by another program since it was opened: "
                "open the pipeline again"
            )
        self.path.write_bytes(self.text.encode("utf-8"))
        return replace(self, saved=self.text)


def read_draft(path: Path, environment_file: str | None = None) -> Draft | None:
    """The model of the pipeline in ``path`` to change, or ``None`` without one."""
    kind = composition_type_of(path)
    if kind not in MODELS:
        return None
    environment = pipeline_environment_file(path, environment_file)
    text = _read(path)
    draft = Draft(path, kind, text, environment, saved=text)
    raw = _defined(draft)
    project = environment.parent / PIPELINES_FOLDER
    folder = project if project in path.parents else path.parent.parent
    for ingestion in ingestions_in(folder).values():
        try:
            tables = read_raw_tables(ingestion, environment)
        except USER_ERRORS:
            continue  # its tables are not offered: it has a page that says why
        definitions = ingestion.parent / DEFINITIONS_FOLDER
        for table in tables:
            found = RawColumns(table.columns)
            if (definitions / f"{table.name}.yaml").is_file():
                found = RawColumns(table.columns, definitions, table.begins)
            elif (definitions / f"{table.table}.yaml").is_file():
                found = RawColumns(table.columns, definitions)
            raw[table.table] = found
    return replace(draft, raw=raw)


def _defined(draft: Draft) -> dict[str, RawColumns]:
    """The tables of the model that ``table_definitions`` has."""
    names = [
        name if draft.is_vault else str(item.get("table") or "").rpartition(".")[2]
        for name, item in draft.section("sources").items()
    ]
    found = {}
    for folder in vault.definition_folders(draft.values, draft.path.parent):
        for name in names:
            if path := folder.file(name):
                fields = Table.load_from_file(str(path)).schema.fields
                columns = tuple(
                    item.name for item in fields if not item.name.startswith("_")
                )
                found.setdefault(name, RawColumns(columns))
    return found


def with_definitions(draft: Draft, table: str) -> dict[str, object]:
    """``table_definitions`` with the folder of ``table``, when the model checks them."""
    folders = draft.values.get("table_definitions")
    found = draft.raw.get(table)
    if not folders or found is None or found.definitions is None:
        return {}
    folder = Path(relpath(found.definitions, draft.path.parent)).as_posix()
    if isinstance(folders, dict):
        if not found.begins or found.begins in folders:
            return {}
        return {"table_definitions": {**folders, found.begins: folder}}
    names = list(folders) if isinstance(folders, list) else [folders]
    if found.begins or folder in names:
        return {}
    return {"table_definitions": [*names, folder]}


def _read(path: Path) -> str:
    """The text of ``path`` with its own line ends, which ``read_text`` changes."""
    return path.read_bytes().decode("utf-8")


@contextmanager
def _kept_variables() -> Generator[None]:
    """Put the variables of the process back: an environment exports its values."""
    before = dict(os.environ)
    try:
        yield
    finally:
        for name in set(os.environ) - set(before):
            del os.environ[name]
        for name, value in before.items():
            if os.environ.get(name) != value:
                os.environ[name] = value
