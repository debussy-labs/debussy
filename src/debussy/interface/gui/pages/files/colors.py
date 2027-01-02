"""The colors of a text, by its language."""

from pathlib import Path

from pygments.lexer import Lexer
from pygments.lexers.configs import IniLexer
from pygments.lexers.data import JsonLexer, YamlLexer
from pygments.lexers.markup import MarkdownLexer
from pygments.lexers.python import PythonLexer
from pygments.lexers.sql import SqlLexer
from pygments.token import Token
from PySide6.QtCore import QTimer
from PySide6.QtGui import QColor, QSyntaxHighlighter, QTextCharFormat, QTextDocument
from PySide6.QtWidgets import QApplication

from debussy.interface.gui.theme import is_dark

#: The end of a file's name -> its language.
LANGUAGES: dict[str, type[Lexer]] = {
    ".yaml": YamlLexer,
    ".yml": YamlLexer,
    ".sql": SqlLexer,
    ".py": PythonLexer,
    ".json": JsonLexer,
    ".md": MarkdownLexer,
    ".ini": IniLexer,
    ".toml": IniLexer,
}
#: A kind of word -> its color over white and over black. The first that fits is used.
_COLORS = (
    (Token.Comment, "#6a737d", "#8b949e"),
    (Token.Name.Tag, "#0b5cad", "#7fb4ff"),
    (Token.Keyword, "#8a2a8f", "#d8a0df"),
    (Token.Literal.String, "#1a6e3c", "#8fce9f"),
    (Token.Literal.Number, "#9a4a00", "#f0b072"),
    (Token.Generic.Heading, "#0b5cad", "#7fb4ff"),
    (Token.Generic.Subheading, "#0b5cad", "#7fb4ff"),
)
_WAIT_MS = 30


def units(text: str) -> int:
    """The length of ``text`` for Qt, which counts some characters twice."""
    return len(text) if text.isascii() else len(text.encode("utf-16-le")) // 2


class Colors(QSyntaxHighlighter):
    """Gives its colors to a document, and again a moment after each change.

    A line may depend on all the ones before it, so the whole text is read.
    """

    def __init__(self, document: QTextDocument, lexer: type[Lexer]) -> None:
        super().__init__(document)
        self._lexer = lexer(stripnl=False, ensurenl=False)
        self._text = ""
        #: Each line -> the start, the length and the color pair of its words.
        self._lines: list[list[tuple[int, int, int]]] = []
        self._timer = QTimer(self, interval=_WAIT_MS, singleShot=True)
        self._timer.timeout.connect(self.read)
        document.contentsChanged.connect(self._timer.start)
        self.read()

    def read(self) -> None:
        """Find the words of the text, and paint the lines that changed."""
        text = self.document().toPlainText()
        if text == self._text:
            return
        self._text = text
        before, self._lines = self._lines, self._words(text)
        for number, words in enumerate(self._lines):
            if number >= len(before) or before[number] != words:
                self.rehighlightBlock(self.document().findBlockByNumber(number))

    def _words(self, text: str) -> list[list[tuple[int, int, int]]]:
        lines: list[list[tuple[int, int, int]]] = [[]]
        column = 0
        for kind, value in self._lexer.get_tokens(text):
            color = next(
                (at for at, (token, *_) in enumerate(_COLORS) if kind in token), None
            )
            if kind in Token.Keyword and len(value) == 1:
                color = None  # Pygments has C as a word of SQL: here it is an alias
            for number, part in enumerate(value.split("\n")):
                if number:
                    lines.append([])
                    column = 0
                length = units(part)
                if color is not None and part.strip():
                    lines[-1].append((column, length, color))
                column += length
        return lines

    def highlightBlock(self, text: str) -> None:
        number = self.currentBlock().blockNumber()
        if number >= len(self._lines):
            return
        dark = is_dark(QApplication.palette())
        for start, length, color in self._lines[number]:
            form = QTextCharFormat()
            form.setForeground(QColor(_COLORS[color][2 if dark else 1]))
            self.setFormat(start, length, form)


def color(document: QTextDocument, name: str | Path) -> Colors | None:
    """Color the ``document`` as the language of the file ``name``."""
    lexer = LANGUAGES.get(Path(name).suffix.lower())
    return Colors(document, lexer) if lexer else None
