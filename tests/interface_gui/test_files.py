"""The editor of text, and the files that it changes."""

import os

import pytest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
pytest.importorskip("PySide6.QtWidgets")

from PySide6.QtCore import QRect, Qt
from PySide6.QtGui import QColor, QTextCursor, QTextDocument
from PySide6.QtTest import QTest
from PySide6.QtWidgets import QApplication, QMessageBox

from debussy.interface.gui.pages.files import texts as module
from debussy.interface.gui.pages.files.code import CodeEditor
from debussy.interface.gui.pages.files.colors import color
from debussy.interface.gui.pages.files.completion import Suggestion, Suggestions
from debussy.interface.gui.pages.files.panel import TextPanel
from debussy.interface.gui.pages.files.texts import FileChanged, Texts
from debussy.pipeline.yaml_keys import Mistake

PIPELINE = (
    "composition_type: rdbms_ingestion\nname: shop  # ours\npipeline:\n  id: shop\n"
)
Key = Qt.Key
CONTROL = Qt.KeyboardModifier.ControlModifier


@pytest.fixture(scope="module")
def app():
    return QApplication.instance() or QApplication([])


def at_the_end(editor):
    editor.moveCursor(QTextCursor.MoveOperation.End)


# -- the colors ---------------------------------------------------------------
def painted(document, line):
    """The texts of a line that have a color."""
    block = document.findBlockByNumber(line)
    found = {}
    for part in block.layout().formats():
        text = block.text()[part.start : part.start + part.length]
        found[text] = part.format.foreground().color().name()
    return found


def test_the_colors_of_yaml(app):
    document = QTextDocument(PIPELINE)
    colors = color(document, "composition.yaml")
    assert set(painted(document, 1)) == {"name", "# ours"}
    cursor = QTextCursor(document.findBlockByNumber(3))
    cursor.insertText("# ")
    colors.read()
    assert set(painted(document, 3)) == {"#   id: shop"}
    assert color(QTextDocument(), "rows.csv") is None
    query = QTextDocument("SELECT c.id FROM a AS c")
    color(query, "a.sql")
    assert set(painted(query, 0)) == {"SELECT", "FROM", "AS"}


def test_the_colors_after_a_character_that_qt_counts_twice(app):
    document = QTextDocument('a: "\U0001f600" # note')
    color(document, "a.yml")
    formats = document.firstBlock().layout().formats()
    assert formats[-1].start == 8


# -- the editor ---------------------------------------------------------------
@pytest.fixture
def editor(app):
    def suggest(text, position):
        start = max(text.rfind(" ", 0, position), text.rfind("\n", 0, position)) + 1
        words = [Suggestion("name", "what it is", "name: "), Suggestion("names")]
        return Suggestions(start, words) if "nothing" not in text else None

    found = CodeEditor(suggest)
    found.resize(500, 300)
    found.show()
    yield found
    found.close()


def test_a_word_is_proposed_and_written(editor):
    QTest.keyClicks(editor, "na")
    assert editor.popup.isVisible()
    assert editor.popup.model().rowCount() == 2
    QTest.keyClick(editor, Key.Key_Tab)
    assert editor.toPlainText() == "name: "
    assert not editor.popup.isVisible()


def test_escape_closes_the_words(editor):
    QTest.keyClicks(editor, "na")
    QTest.keyClick(editor, Key.Key_Escape)
    assert not editor.popup.isVisible()
    editor.accept_word()  # with nothing chosen it writes nothing more than the word
    QTest.keyClick(editor, Key.Key_Space, CONTROL)
    assert editor.popup.isVisible()
    QTest.keyClicks(editor, " ")
    assert not editor.popup.isVisible()


def test_when_no_word_shows(editor):
    for text in ("zz", "names", "nothing na"):
        editor.setPlainText(text)
        at_the_end(editor)
        editor.complete()
        assert not editor.popup.isVisible(), text
    editor.setPlainText("")
    editor.complete()
    assert not editor.popup.isVisible()
    editor.complete(asked=True)
    assert editor.popup.isVisible()
    QTest.keyClicks(editor, "nam")
    QTest.keyClick(editor, Key.Key_Backspace)
    assert editor.popup.isVisible()
    editor.setReadOnly(True)
    editor.complete()
    assert not editor.popup.isVisible()


def test_a_word_after_a_character_that_qt_counts_twice(editor):
    editor.setPlainText("\U0001f600 na")
    at_the_end(editor)
    editor.complete()
    editor.accept_word()
    assert editor.toPlainText() == "\U0001f600 name: "


def test_a_new_line_keeps_the_place(editor):
    editor.suggest = None
    for before, after in (
        ("  a: 1", "  "),
        ("pipeline:", "  "),
        ("  - columns:", "      "),
        ("", ""),
    ):
        editor.setPlainText(before)
        at_the_end(editor)
        QTest.keyClick(editor, Key.Key_Return)
        assert editor.toPlainText() == f"{before}\n{after}"


def test_tab_moves_the_lines(editor):
    editor.suggest = None
    QTest.keyClick(editor, Key.Key_Tab)
    assert editor.toPlainText() == "  "
    editor.setPlainText("a\n b\n   c")
    editor.selectAll()
    QTest.keyClick(editor, Key.Key_Tab)
    assert editor.toPlainText() == "  a\n   b\n     c"
    for expected in ("a\n b\n   c", "a\nb\n c"):
        editor.selectAll()
        QTest.keyClick(editor, Key.Key_Backtab)
        assert editor.toPlainText() == expected


def test_a_mistake_is_underlined(editor):
    editor.setPlainText("a: 1\nb")
    editor.show_mistakes([Mistake(1, 0, 9, "no"), Mistake(7, 0, 1, "gone")])
    marks = [m for m in editor.extraSelections() if m.cursor.hasSelection()]
    assert [mark.cursor.selectedText() for mark in marks] == ["b"]
    picture = editor.grab().toImage()
    numbers = QRect(0, 0, editor.numbers_width(), picture.height())
    red = QColor("#b3261e").red()
    colors = {
        picture.pixelColor(x, y).getRgb()[:3]
        for x in range(numbers.width())
        for y in range(numbers.height())
    }
    assert any(r >= red - 20 and g < 90 for r, g, _ in colors)


def test_it_scrolls_with_its_numbers(editor):
    editor.setPlainText("\n".join("abc"[n % 3] for n in range(1000)))
    wide = editor.numbers_width()
    at_the_end(editor)
    QApplication.processEvents()
    assert editor.numbers_width() == wide
    assert editor._numbers.sizeHint().width() == wide
    editor.setPlainText("")
    assert editor.numbers_width() < wide


# -- the files ----------------------------------------------------------------
@pytest.fixture
def folder(tmp_path):
    (tmp_path / "composition.yaml").write_text(PIPELINE, encoding="utf-8")
    (tmp_path / "query.sql").write_text("SELECT 1\n", encoding="utf-8")
    (tmp_path / "rows.bin").write_bytes(b"\0")
    return tmp_path


@pytest.fixture
def panel(app, folder):
    found = TextPanel(Texts(), lambda: ["shop_db"])
    found.show()
    found.show_files(sorted(folder.iterdir()), folder)
    yield found
    found.close()


def write(panel, text):
    at_the_end(panel.editor)
    panel.editor.insertPlainText(text)


def test_change_a_file(panel, folder):
    saved = []
    panel.saved.connect(saved.append)
    assert [panel.files.itemText(n) for n in range(panel.files.count())] == [
        "composition.yaml",
        "query.sql",
    ]
    assert not panel.save_button.isEnabled()
    write(panel, "  retries: 1\n")
    assert panel.note.text() == "Not saved yet"
    assert panel.place.text() == "Line 6, column 1"
    panel.undo_button.click()
    assert not panel.save_button.isEnabled()
    panel.redo_button.click()
    panel.set_busy(True)
    panel.save()
    assert not saved
    panel.set_busy(False)
    panel.save_button.click()
    path = folder / "composition.yaml"
    assert saved == [path]
    assert path.read_text(encoding="utf-8") == f"{PIPELINE}  retries: 1\n"
    assert panel.note.text() == ""


def test_the_changes_stay_when_another_file_shows(panel, folder):
    write(panel, "# mine")
    panel.files.setCurrentIndex(1)
    panel.files.activated.emit(1)
    assert panel.editor.toPlainText() == "SELECT 1\n"
    assert panel.editor.suggest is None
    panel.show_files(sorted(folder.iterdir()), folder)  # the one that shows stays
    assert panel.path.name == "query.sql"
    panel.show_file(folder / "composition.yaml")
    assert panel.editor.toPlainText().endswith("# mine")
    panel.undo_button.click()
    assert panel.editor.toPlainText() == PIPELINE


def test_the_mistakes_show_as_they_are_written(panel, folder):
    write(panel, "  retry: 1\n")
    panel.check()
    assert panel.problem.text() == (
        "Line 5: retry is not a key of pipeline. Did you mean retries?"
    )
    (folder / "table.yaml").write_text("a: [", encoding="utf-8")
    panel.show_file(folder / "table.yaml")
    assert panel.problem.text().startswith("Line 1: Expected")
    panel.show_file(folder / "query.sql")
    assert panel.problem.text() == ""


def test_it_proposes_keys_and_connections(panel):
    write(panel, "source: {type: mysql, connection: shop_db}\n  ")
    panel.editor.setPlainText(PIPELINE + "source:\n  connection: s")
    at_the_end(panel.editor)
    panel.editor.complete()
    panel.editor.accept_word()
    assert panel.editor.toPlainText().endswith("connection: shop_db")


def test_find(panel):
    QTest.keyClick(panel.editor, Key.Key_F, CONTROL)
    panel.search.setText("shop")
    for line in (1, 3, 1):
        panel.find_next()
        assert panel.editor.textCursor().blockNumber() == line
    panel.search.setText("nowhere")
    panel.find_next()
    assert panel.editor.textCursor().blockNumber() == 1
    assert "is not in this file" in panel.problem.text()


def test_a_file_that_another_program_changed(panel, folder, monkeypatch):
    path, button = folder / "composition.yaml", QMessageBox.StandardButton
    answers = [button.Cancel, button.Save, button.Discard]
    monkeypatch.setattr(QMessageBox, "question", lambda *_: answers.pop(0))
    write(panel, "# mine")
    path.write_text("name: theirs\n", encoding="utf-8")
    panel.save()
    assert path.read_text(encoding="utf-8") == "name: theirs\n"
    assert panel.save_button.isEnabled()
    panel.save()
    assert path.read_text(encoding="utf-8").endswith("# mine")
    write(panel, "# more")
    path.write_text("name: theirs\n", encoding="utf-8")
    panel.save()
    assert panel.editor.toPlainText() == "name: theirs\n"
    assert not panel.save_button.isEnabled()
    # Without changes here, it shows the new text.
    path.write_text("name: again\n", encoding="utf-8")
    panel.show_file(path)
    assert panel.editor.toPlainText() == "name: again\n"


def test_a_file_that_cannot_be_written(panel, monkeypatch):
    def refuse(*_):
        raise PermissionError("not yours")

    monkeypatch.setattr(panel._texts, "save", refuse)
    write(panel, "# mine")
    panel.save()
    assert panel.problem.text() == "not yours"


def test_the_ends_of_line_stay(app, tmp_path):
    path, texts = tmp_path / "a.yaml", Texts()
    path.write_bytes(b"a: 1\r\nb: 2\r\n")
    text = texts.open(path)
    QTextCursor(text.document).insertText("# é\n")
    assert texts.changed() == [path]
    texts.save(path)
    assert path.read_bytes() == "# é\r\na: 1\r\nb: 2\r\n".encode()
    assert texts.open(path) is text
    path.unlink()
    QTextCursor(text.document).insertText("# ")
    texts.save(path)  # a file that is gone comes back
    assert path.exists()
    path.write_text("other", encoding="utf-8")
    QTextCursor(text.document).insertText("# ")
    with pytest.raises(FileChanged):
        texts.save(path)


def test_files_that_are_only_to_read(panel, folder, monkeypatch):
    monkeypatch.setattr(module, "_MOST_TEXT", 10)
    for name, content, why in (
        ("a.txt", b"x" * 11, "too large"),
        ("b.txt", b"\0", "not a text"),
        ("c.txt", b"\xff", "UTF-8"),
    ):
        (folder / name).write_bytes(content)
        panel.show_file(folder / name)
        assert panel.editor.isReadOnly()
        assert why in panel.note.text()
