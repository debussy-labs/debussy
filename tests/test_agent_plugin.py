"""The agent plugin (``plugins/debussy``): its version, and the commands its skill names.

CI also runs ``claude plugin validate`` on it (the "Agent plugin" job).
"""

import argparse
import io
import json
import re
import shlex
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest
import yaml

from debussy import __version__, cli
from debussy.core import local

REPO_ROOT = Path(__file__).resolve().parents[1]
PLUGIN = REPO_ROOT / "plugins/debussy"
SKILL = PLUGIN / "skills/pipelines/SKILL.md"
DOCS = sorted(PLUGIN.rglob("*.md"))
PRE_RELEASES = {"a": "alpha", "b": "beta", "rc": "rc", ".dev": "dev"}

_BLOCK = re.compile(r"^```bash\n(.*?)^```", re.MULTILINE | re.DOTALL)
_INLINE = re.compile(r"`(debussy [^`\n]+)`")
_LINK = re.compile(r"\]\(([^)\s]+)\)")
_ON_MAIN = "https://github.com/debussy-labs/debussy/blob/main/"


def semantic_version(version: str) -> str:
    """A Python version as a semantic one, which plugins use: 2.0.0rc2, 2.0.0-rc.2."""
    release, kind, number = re.fullmatch(
        r"([\d.]+?)(?:(a|b|rc|\.dev)(\d+))?", version
    ).groups()
    return f"{release}-{PRE_RELEASES[kind]}.{number}" if kind else release


def blocks(text: str) -> list[str]:
    """The lines of the ``bash`` blocks."""
    return [line for block in _BLOCK.findall(text) for line in block.splitlines()]


def commands(text: str) -> list[str]:
    """Every ``debussy`` command of a text, in a block or in a sentence."""
    in_blocks = [
        line[line.index("debussy ") :]
        for line in blocks(text)
        if re.search(r"(^|&& )debussy ", line)
    ]
    return in_blocks + _INLINE.findall(_BLOCK.sub("", text))


def unknown_words(command: str) -> list[str]:
    """The subcommands and options of ``command`` that ``debussy`` does not have."""
    parser = cli.make_parser()
    unknown = []
    # `<run id>` is one word.
    for word in shlex.split(re.sub(r"<[^>]*>", "X", command))[1:]:
        choices = next(
            (
                action.choices
                for action in parser._actions
                if isinstance(action, argparse._SubParsersAction)
            ),
            None,
        )
        if word.startswith("-"):
            if word not in parser._option_string_actions:
                unknown.append(word)
        elif choices is not None and word != "X":
            if word not in choices:
                return [*unknown, word]
            parser = choices[word]
    return unknown


@pytest.mark.parametrize(
    ("version", "expected"),
    [
        ("2.0.0", "2.0.0"),
        ("2.0.0rc2", "2.0.0-rc.2"),
        ("2.1.0.dev1", "2.1.0-dev.1"),
        ("2.1.0b1", "2.1.0-beta.1"),
    ],
)
def test_a_semantic_version(version, expected):
    assert semantic_version(version) == expected


def test_the_plugin_has_the_version_of_debussy():
    # A release tags it debussy--v<version> (release.yml).
    manifest = json.loads((PLUGIN / ".claude-plugin/plugin.json").read_text())
    assert manifest["version"] == semantic_version(__version__)


def test_the_marketplace_has_the_plugin():
    marketplace = REPO_ROOT / ".claude-plugin/marketplace.json"
    (entry,) = json.loads(marketplace.read_text())["plugins"]
    manifest = json.loads((PLUGIN / ".claude-plugin/plugin.json").read_text())
    assert entry["name"] == manifest["name"]
    assert REPO_ROOT / entry["source"]["path"] == PLUGIN
    # A release moves the branch the marketplace reads.
    release = (REPO_ROOT / ".github/workflows/release.yml").read_text()
    assert f"git/refs/heads/{entry['source']['ref']}" in release
    assert "version" not in entry  # the manifest has it


def test_what_is_not_a_command_is_found():
    assert unknown_words("debussy validate x.yaml --json") == []
    assert unknown_words("debussy deploy x.yaml") == ["deploy"]
    assert unknown_words("debussy schema fix x.yaml") == ["fix"]
    assert unknown_words("debussy run x.yaml --strict") == ["--strict"]


@pytest.mark.parametrize("doc", DOCS, ids=lambda doc: doc.name)
def test_the_commands_of_the_plugin_exist(doc):
    text = doc.read_text()
    unknown = {
        command: words
        for command in commands(text)
        if (words := unknown_words(command))
    }
    assert unknown == {}


def test_the_skill_names_its_commands():
    assert len(commands(SKILL.read_text())) > 10


@pytest.mark.parametrize("doc", DOCS, ids=lambda doc: doc.name)
def test_the_links_of_the_plugin_lead_to_a_file(doc):
    for link in _LINK.findall(doc.read_text()):
        target = link.split("#")[0]
        if target.startswith(_ON_MAIN):
            assert (REPO_ROOT / target.removeprefix(_ON_MAIN)).is_file(), link
        elif not target.startswith("https://"):
            assert (doc.parent / target).is_file(), link


@pytest.fixture
def shop(tmp_path, monkeypatch):
    """An empty folder, and the path of the SQLite file of the connection ``shop_db``."""
    for name in (local.LOCAL_HOME_VARIABLE, local.ENVIRONMENT_FILE_VARIABLE):
        monkeypatch.delenv(name, raising=False)
    for name in ("DEBUSSY__NOCLOUD__STORAGE_ROOT", "DEBUSSY__NOCLOUD__WAREHOUSE"):
        monkeypatch.setenv(name, "")  # restored after
    database = tmp_path / "shop.db"
    monkeypatch.setenv(
        "DEBUSSY__CONNECTION__SHOP_DB",
        json.dumps({"type": "sqlite", "path": str(database)}),
    )
    monkeypatch.chdir(tmp_path)
    return database


def run_command(line: str) -> list[str]:
    """Run a command of a text, which has to succeed. Returns its words."""
    words = shlex.split(line)[1:]
    out = io.StringIO()
    assert cli.main(words, out=out) == cli.EXIT_OK, f"{line}\n{out.getvalue()}"
    if "--json" in words:
        assert json.loads(out.getvalue())["ok"] is True
    return words


def test_the_commands_of_the_skill_run_from_sqlite_to_duckdb(shop, monkeypatch):
    """The skill's own commands, as they are written, with a SQLite source."""
    duckdb = pytest.importorskip("duckdb")
    connection = sqlite3.connect(shop)
    connection.executescript(
        "CREATE TABLE customers (id INTEGER PRIMARY KEY, updated_at TIMESTAMP);"
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, updated_at TIMESTAMP);"
        "INSERT INTO customers VALUES (1, '2026-01-01 10:00:00');"
        "INSERT INTO orders VALUES (1, '2026-01-01 10:00:00'), (2, '2026-01-02 10:00');"
    )
    connection.close()

    ran = []
    for line in blocks(SKILL.read_text()):
        if line.startswith("cd "):
            monkeypatch.chdir(line.removeprefix("cd "))
        elif line.startswith("debussy ") and "<" not in line:
            ran.append(run_command(line)[0])
    assert ran == ["new", "new", "schema", "validate", "plan", "run"]
    with duckdb.connect(".debussy/local/data/warehouse.duckdb") as warehouse:
        rows = warehouse.execute("SELECT id FROM debussy_raw.sqlite_shop_orders")
        assert rows.fetchall() == [(1,)]


def test_the_skill_generates_ingests_and_transforms_a_shop(shop, monkeypatch):
    """synthetic-data.md and then transformations.md, as they are written."""
    duckdb = pytest.importorskip("duckdb")
    pytest.importorskip("faker")
    text = (SKILL.parent / "references/synthetic-data.md").read_text()
    run_command("debussy new project shop --set platform=none --no-input")
    monkeypatch.chdir("shop")
    create, *others = blocks(text)
    run_command(create)
    pipeline = Path("pipelines/shop_data/composition.yaml")
    written = yaml.safe_load(pipeline.read_text())
    (edited,) = re.findall(r"^```yaml\n(.*?)^```", text, re.MULTILINE | re.DOTALL)
    edited = yaml.safe_load(edited)
    names = [movement["name"] for movement in edited["movements"]]
    assert [movement["name"] for movement in written["movements"]] == names
    pipeline.write_text(yaml.safe_dump(written | edited, sort_keys=False))

    for line in others:
        run_command(line)
    with (
        closing(sqlite3.connect(shop)) as source,
        duckdb.connect(".debussy/local/data/warehouse.duckdb") as warehouse,
    ):
        for name in names:
            query = f"SELECT count(DISTINCT {name.removesuffix('s')}_id) FROM"
            (rows,) = source.execute(f"{query} {name}").fetchone()
            raw = f"debussy_raw.sqlite_shop_{name}"
            assert warehouse.execute(f"{query} {raw}").fetchone() == (rows,), name
            assert rows > 0

    text = (SKILL.parent / "references/transformations.md").read_text()
    create, *others, check = blocks(text)
    run_command(create)
    files = re.findall(r"^`(\S+\.sql)`:\n\n```sql\n(.*?)^```", text, re.M | re.S)
    assert [Path(path).stem for path, _ in files] == ["daily_sales", "customer_summary"]
    for path, sql in files:
        Path(path).write_text(sql)
    (movements,) = re.findall(r"^```yaml\n(.*?)^```", text, re.MULTILINE | re.DOTALL)
    with open("pipelines/shop_analytics/composition.yaml", "a") as pipeline_file:
        pipeline_file.write(movements)
    for line in others:
        run_command(line)

    code = shlex.split(check)[2]
    shown = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert "expected" in shown.stdout, shown.stderr
    with (
        closing(sqlite3.connect(shop)) as source,
        duckdb.connect(".debussy/local/data/warehouse.duckdb") as warehouse,
    ):
        for name in names:
            (rows,) = source.execute(f"SELECT count(*) FROM {name}").fetchone()
            cleaned = f"SELECT count(*) FROM debussy_trusted.{name}"
            assert warehouse.execute(cleaned).fetchone() == (rows,), name
        (expected,) = source.execute(
            "SELECT sum(i.quantity * p.price) FROM order_items i"
            " JOIN products p USING (product_id) JOIN orders o USING (order_id)"
            " WHERE o.status <> 'cancelled'"
        ).fetchone()
        revenue = "SELECT sum(revenue) FROM debussy_refined.daily_sales"
        assert float(warehouse.execute(revenue).fetchone()[0]) == pytest.approx(
            expected
        )
        (accounts,) = source.execute(
            "SELECT count(*) FROM customers WHERE deleted_at IS NULL"
        ).fetchone()
        summary = "SELECT count(*) FROM debussy_refined.customer_summary"
        assert warehouse.execute(summary).fetchone() == (accounts,)
