"""The texts that the user changes, until they are in the files."""

from dataclasses import dataclass
from pathlib import Path

from PySide6.QtGui import QFontDatabase, QTextDocument
from PySide6.QtWidgets import QPlainTextDocumentLayout

from debussy.application.errors import ApplicationError
from debussy.interface.gui.pages.files.colors import Colors, color

#: The largest file to change here, in characters: a log or a data file may be large.
_MOST_TEXT = 200_000


class FileChanged(ApplicationError):
    """Another program changed the file after it was read."""


@dataclass
class Text:
    """The text of a file, and what the user did to it."""

    path: Path
    document: QTextDocument
    #: What the file had when it was read, with its ends of line.
    saved: str
    #: Why it cannot be changed here.
    read_only: str = ""
    colors: Colors | None = None

    @property
    def is_changed(self) -> bool:
        return self.document.isModified()


def _read(path: Path) -> tuple[str, str]:
    """The text of a file, and why it cannot be changed here."""
    with path.open(encoding="utf-8", errors="replace", newline="") as file:
        text = file.read(_MOST_TEXT + 1)
    if "\0" in text:
        return "This file is not a text.", "It is not a text"
    if len(text) > _MOST_TEXT:
        rest = "\n\n... The file goes on: open it in an editor."
        return f"{text[:_MOST_TEXT]}{rest}", "It is too large to change here"
    if "\ufffd" in text:
        return text, "It is not in UTF-8, so it is not changed here"
    return text, ""


class Texts:
    """The texts that were open, each with its changes and what undoes them."""

    def __init__(self) -> None:
        self._texts: dict[Path, Text] = {}

    def open(self, path: Path) -> Text:
        """The text of the file ``path``, or what the user was changing in it."""
        found = self._texts.get(path)
        if found is not None and found.is_changed:
            return found
        content, read_only = _read(path)
        if found is not None and found.saved == content:
            return found
        return self._load(path, content, read_only)

    def _load(self, path: Path, content: str, read_only: str) -> Text:
        document = QTextDocument()
        document.setDocumentLayout(QPlainTextDocumentLayout(document))
        document.setDefaultFont(
            QFontDatabase.systemFont(QFontDatabase.SystemFont.FixedFont)
        )
        document.setPlainText(content)
        document.setModified(False)
        text = Text(path, document, content, read_only)
        text.colors = color(document, path)
        self._texts[path] = text
        return text

    def changed(self) -> list[Path]:
        """The files whose changes are not saved."""
        return [path for path, text in self._texts.items() if text.is_changed]

    def forget(self, path: Path) -> None:
        """Lose the changes of a file."""
        self._texts.pop(path, None)

    def save(self, path: Path, replace: bool = False) -> None:
        """Write the text in its file, in the way it had.

        When another program changed the file, it is an error, unless it is to
        ``replace`` that.
        """
        text = self._texts[path]
        try:
            current = _read(path)[0]
        except FileNotFoundError:
            current = text.saved
        if current != text.saved and not replace:
            raise FileChanged(f"Another program changed {path.name}")
        content = text.document.toPlainText()
        if "\r\n" in text.saved:
            content = content.replace("\n", "\r\n")
        path.write_text(content, encoding="utf-8", newline="")
        text.saved = content
        text.document.setModified(False)
