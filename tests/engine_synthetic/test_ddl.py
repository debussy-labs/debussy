"""The tables the engine creates, in SQLite and as the SQL of the other databases."""

import pytest
import sqlalchemy
from sqlalchemy.schema import CreateIndex, CreateTable

from debussy.engine.synthetic import ddl
from debussy.engine.synthetic.definitions import read_tables
from debussy.routing import rdbms
from tests.engine_synthetic.tables import child, column, table


def _described() -> dict:
    movement = table(
        columns=[
            column(
                "code",
                "VARCHAR(20)",
                {"sequence": {}, "unique": True},
                description="It's 100% unique",
            ),
            # Not unique in the database: a null, and a text too long for a key.
            column(
                "nick",
                "VARCHAR(20)",
                {"faker": "name", "unique": True},
                null_fraction=0.5,
            ),
            column("bio", "VARCHAR", {"faker": "text", "unique": True}),
            column("parent", "BIGINT", {"reference": {}}),
        ],
        description="Things",
        foreign_keys=[
            {
                "columns": ["parent"],
                "references": {"movement": "things", "columns": ["things_id"]},
            }
        ],
    )
    return movement


def _sql(database: str) -> str:
    entry = rdbms.find(database)
    metadata = ddl.metadata(read_tables([_described()]), entry)
    dialect = sqlalchemy.make_url(f"{database}://").get_dialect()()
    (found,) = metadata.sorted_tables
    statements = [CreateTable(found), *(CreateIndex(index) for index in found.indexes)]
    return "\n".join(str(s.compile(dialect=dialect)) for s in statements)


def test_the_statements_of_a_table():
    sql = _sql("postgresql")
    assert "things_id BIGINT NOT NULL" in sql
    assert "parent BIGINT, " in sql
    assert "CONSTRAINT pk_things PRIMARY KEY (things_id)" in sql
    assert "CONSTRAINT uq_things_code UNIQUE (code)" in sql
    assert sql.count("UNIQUE") == 1
    assert "FOREIGN KEY(parent) REFERENCES things (things_id)" in sql
    assert "CREATE INDEX ix_things_parent ON things (parent)" in sql


@pytest.fixture
def engine(tmp_path):
    engine = sqlalchemy.create_engine(f"sqlite:///{tmp_path}/shop.db")
    yield engine
    engine.dispose()


def _metadata(*movements):
    tables = read_tables(movements)
    return tables, ddl.metadata(tables, rdbms.find("sqlite"))


def test_a_table_is_created_once(engine):
    _, metadata = _metadata(child("things"), table())
    assert ddl.prepare(engine, metadata)["created"] == ["things", "children"]
    assert ddl.prepare(engine, metadata) == {"created": [], "added": []}


def test_a_new_column_is_added_when_it_may_be_null(engine):
    ddl.prepare(engine, _metadata(table())[1])
    new = column("extra", "INTEGER", {"constant": 1}, null_fraction=0.1)
    _, metadata = _metadata(table(columns=[new]))
    assert ddl.prepare(engine, metadata)["added"] == ["things.extra"]
    assert ddl.prepare(engine, metadata)["added"] == []
    _, metadata = _metadata(table(columns=[column("x", "INTEGER", {"constant": 1})]))
    with pytest.raises(ValueError, match="Table things exists without the column x"):
        ddl.prepare(engine, metadata)


class _Connection:
    """A connection of another database, which keeps the statements it gets."""

    def __init__(self, dialect):
        self.dialect = dialect
        self.statements = []

    def exec_driver_sql(self, sql):
        self.statements.append(sql)

    def execute(self, statement):
        self.statements.append(str(statement.compile(dialect=self.dialect)))


@pytest.mark.parametrize(
    ("database", "expected"),
    [
        ("mysql", ["ALTER TABLE things ADD x INT COMMENT 'It''s new'"]),
        (
            "postgresql",
            [
                "ALTER TABLE things ADD x INTEGER",
                "COMMENT ON COLUMN things.x IS 'It''s new'",
            ],
        ),
    ],
)
def test_the_comment_of_a_new_column(monkeypatch, database, expected):
    new = column(
        "x", "INTEGER", {"constant": 1}, null_fraction=0.1, description="It's new"
    )
    metadata = ddl.metadata(read_tables([table(columns=[new])]), rdbms.find(database))
    (found,) = metadata.sorted_tables
    connection = _Connection(sqlalchemy.make_url(f"{database}://").get_dialect()())
    present = [{"name": c.name} for c in found.columns if c.name != "x"]

    class Inspector:
        def get_columns(self, name):
            return present

    monkeypatch.setattr(ddl, "inspect", lambda connection: Inspector())
    ddl._add_columns(connection, found)
    assert [s.strip() for s in connection.statements] == expected


def test_the_tables_are_emptied_with_their_references(engine):
    tables, metadata = _metadata(_described(), child("things"))
    ddl.prepare(engine, metadata)
    things, children = (metadata.tables[name] for name in ("things", "children"))
    times = {"created_at": "2026-01-01", "updated_at": "2026-01-01"}

    @sqlalchemy.event.listens_for(engine, "connect")
    def _on(connection, _record):
        connection.execute("PRAGMA foreign_keys = ON")

    engine.dispose()
    with engine.begin() as connection:
        for number, parent in ((1, None), (2, 1), (3, 2)):
            row = {"things_id": number, "parent": parent, "code": number, "bio": ""}
            connection.execute(things.insert().values(**row, **times))
        connection.execute(
            children.insert().values(children_id=1, things_id=3, **times)
        )
    ddl.empty(engine, metadata, tables)
    with engine.connect() as connection:
        for found in (things, children):
            count = sqlalchemy.select(sqlalchemy.func.count()).select_from(found)
            assert connection.execute(count).scalar() == 0
