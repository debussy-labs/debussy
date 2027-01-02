"""The diagram of the warehouse: its tables, with the lines of the models that wrote them.

A warehouse declares no key. The data vaults and the star schemas of the project say the
ones of their tables.
"""

from collections.abc import Collection, Mapping
from pathlib import Path

from debussy.application.browser import place_of, warehouse_columns, warehouse_tables
from debussy.application.environment import (
    pipeline_environment_file,
    project_environment_file,
)
from debussy.application.errors import USER_ERRORS
from debussy.application.modeling.diagram import (
    MODELS,
    MOST_TABLES,
    Column,
    Diagram,
    DiagramTable,
    Relation,
    Role,
    model_diagram,
)
from debussy.application.new.project import PIPELINES_FOLDER
from debussy.core.config.loading import composition_type_of

#: The dataset and the name of a table, in lower case.
_Place = tuple[str, str]


def warehouse_diagram(
    containing: str = "",
    without: Collection[str] = (),
    environment_file: str | None = None,
) -> Diagram:
    """The tables of the warehouse whose names have ``containing``.

    The ones of the layers in ``without`` are left out.
    """
    file = project_environment_file(environment_file)
    wanted = containing.lower()
    found = [
        table
        for table in warehouse_tables(str(file))
        if wanted in table.sql.lower() and table.layer not in without
    ]
    shown = found[:MOST_TABLES]
    columns = warehouse_columns([t.sql for t in shown], str(file)) if shown else {}
    names = [table.name.lower() for table in shown]
    models, lines = _models(file.parent, environment_file)
    tables = {}
    for table in shown:
        place = _lower(table.dataset, table.name)
        # A table with the same name in two datasets needs the dataset to tell them apart.
        is_alone = names.count(table.name.lower()) == 1
        title = table.name if is_alone else f"{table.dataset}.{table.name}"
        model = models.get(place)
        keys = {c.name.lower() for c in model.columns if c.is_key} if model else set()
        tables[place] = DiagramTable(
            title,
            model.role if model else Role.TABLE,
            tuple(Column(c, kind, c.lower() in keys) for c, kind in columns[table.sql]),
            table.group,
        )
    return Diagram(
        tuple(tables.values()),
        tuple(
            Relation(tables[start].name, column, tables[end].name)
            for start, column, end in lines
            if start in tables and end in tables
        ),
        left_out=len(found) - len(shown),
    )


def _lower(dataset: str, table: str) -> _Place:
    return dataset.lower(), table.lower()


def _models(
    project: Path, environment_file: str | None
) -> tuple[Mapping[_Place, DiagramTable], list[tuple[_Place, str, _Place]]]:
    """The tables that the models of the project write, and the lines between them."""
    tables = {}
    lines = []
    for path in sorted((project / PIPELINES_FOLDER).rglob("*")):
        config = MODELS.get(composition_type_of(path) or "")
        if config is None:
            continue
        try:
            begin, model = config.read_named_model(
                path, pipeline_environment_file(path, environment_file)
            )
        except USER_ERRORS:  # its own page says what is wrong with it
            continue
        found = model_diagram(model)
        places = {
            table.name: _lower(*place_of(f"{begin}{table.name}"))
            for table in found.tables
        }
        tables |= {places[table.name]: table for table in found.tables}
        lines += [(places[r.start], r.column, places[r.end]) for r in found.relations]
    return tables, lines
