"""An editor of text, with the numbers of the lines and the words that fit."""

from collections.abc import Sequence

from PySide6.QtCore import QRect, QSize, Qt
from PySide6.QtGui import (
    QColor,
    QFontDatabase,
    QPainter,
    QPalette,
    QStandardItem,
    QStandardItemModel,
    QTextCharFormat,
    QTextCursor,
)
from PySide6.QtWidgets import (
    QCompleter,
    QHeaderView,
    QPlainTextEdit,
    QTextEdit,
    QTreeView,
    QWidget,
)

from debussy.interface.gui.pages.files.completion import (
    Suggest,
    Suggestion,
    matching,
)
from debussy.interface.gui.theme import is_dark
from debussy.pipeline.yaml_keys import Mistake

_TAB = "  "
_MARGIN = 8
_MOST_ROWS = 10
_POPUP_WIDTH = 460
_Key = Qt.Key


def _python_index(text: str, position: int) -> int:
    """The place in ``text`` of a ``position`` of Qt, which counts in UTF-16."""
    if text.isascii():
        return position
    return len(text.encode("utf-16-le")[: position * 2].decode("utf-16-le", "ignore"))


class _Numbers(QWidget):
    """The numbers of the lines, at the left of the text."""

    def __init__(self, editor: "CodeEditor") -> None:
        super().__init__(editor)
        self._editor = editor

    def sizeHint(self) -> QSize:
        return QSize(self._editor.numbers_width(), 0)

    def paintEvent(self, event) -> None:
        self._editor.paint_numbers(self, event.rect())


class CodeEditor(QPlainTextEdit):
    """A text in a language. ``suggest`` says what fits where the cursor is."""

    def __init__(self, suggest: Suggest | None = None) -> None:
        super().__init__()
        self.suggest = suggest
        self.setFont(QFontDatabase.systemFont(QFontDatabase.SystemFont.FixedFont))
        self.setLineWrapMode(QPlainTextEdit.LineWrapMode.NoWrap)
        self._mistakes: list[Mistake] = []
        self._numbers = _Numbers(self)
        self._words = QStandardItemModel(self)
        self.popup = QTreeView()
        self.popup.setRootIsDecorated(False)
        self.popup.setHeaderHidden(True)
        self.completer = QCompleter(self._words, self)
        self.completer.setPopup(self.popup)
        self.completer.setWidget(self)
        self.completer.setMaxVisibleItems(_MOST_ROWS)
        mode = QCompleter.CompletionMode.UnfilteredPopupCompletion
        self.completer.setCompletionMode(mode)
        self.completer.activated.connect(lambda *_: self.accept_word())
        self._found: list[Suggestion] = []
        self._start = 0
        self.blockCountChanged.connect(self._place_numbers)
        self.updateRequest.connect(self._scrolled)
        self.cursorPositionChanged.connect(self._mark)
        self._place_numbers()
        self._mark()

    # -- the numbers of the lines ------------------------------------------
    def numbers_width(self) -> int:
        digits = max(2, len(str(self.blockCount())))
        return self.fontMetrics().horizontalAdvance("9") * digits + 2 * _MARGIN

    def _place_numbers(self, *_) -> None:
        self.setViewportMargins(self.numbers_width(), 0, 0, 0)
        area = self.contentsRect()
        self._numbers.setGeometry(
            QRect(area.left(), area.top(), self.numbers_width(), area.height())
        )

    def _scrolled(self, area: QRect, moved: int) -> None:
        if moved:
            self._numbers.scroll(0, moved)
        else:
            self._numbers.update(0, area.y(), self._numbers.width(), area.height())

    def resizeEvent(self, event) -> None:
        super().resizeEvent(event)
        self._place_numbers()

    def paint_numbers(self, widget: QWidget, area: QRect) -> None:
        """Paint the numbers of the lines that show. A mistake has its own in red."""
        palette = self.palette()
        painter = QPainter(widget)
        painter.fillRect(area, palette.color(QPalette.ColorRole.AlternateBase))
        painter.setFont(self.font())
        wrong = {mistake.line for mistake in self._mistakes}
        muted = palette.color(QPalette.ColorRole.PlaceholderText)
        block = self.firstVisibleBlock()
        while block.isValid():
            box = self.blockBoundingGeometry(block).translated(self.contentOffset())
            if box.top() > area.bottom():
                break
            number = block.blockNumber()
            painter.setPen(self._red() if number in wrong else muted)
            painter.drawText(
                QRect(
                    0, round(box.top()), widget.width() - _MARGIN, round(box.height())
                ),
                Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                str(number + 1),
            )
            block = block.next()
        painter.end()

    def _red(self) -> QColor:
        return QColor("#ff9a92" if is_dark(self.palette()) else "#b3261e")

    # -- the marks ---------------------------------------------------------
    def show_mistakes(self, mistakes: Sequence[Mistake]) -> None:
        """Underline what is wrong."""
        self._mistakes = list(mistakes)
        self._mark()
        self._numbers.update()

    def _mark(self) -> None:
        marks = []
        if not self.isReadOnly():
            line = QTextEdit.ExtraSelection()
            color = self.palette().color(QPalette.ColorRole.Highlight)
            color.setAlpha(28)
            line.format.setBackground(color)
            line.format.setProperty(QTextCharFormat.Property.FullWidthSelection, True)
            line.cursor = self.textCursor()
            line.cursor.clearSelection()
            marks.append(line)
        for mistake in self._mistakes:
            block = self.document().findBlockByNumber(mistake.line)
            if not block.isValid():
                continue
            mark = QTextEdit.ExtraSelection()
            style = QTextCharFormat.UnderlineStyle.WaveUnderline
            mark.format.setUnderlineStyle(style)
            mark.format.setUnderlineColor(self._red())
            mark.cursor = QTextCursor(block)
            last = max(block.length() - 1, 0)
            start = min(mistake.column, max(last - 1, 0))
            mark.cursor.setPosition(block.position() + start)
            mark.cursor.setPosition(
                block.position() + min(start + mistake.length, last),
                QTextCursor.MoveMode.KeepAnchor,
            )
            marks.append(mark)
        self.setExtraSelections(marks)

    # -- the words that fit ------------------------------------------------
    def complete(self, asked: bool = False) -> None:
        """Show what fits at the cursor. Without being ``asked``, only for a word."""
        self.popup.hide()
        if self.suggest is None or self.isReadOnly():
            return
        text = self.toPlainText()
        position = _python_index(text, self.textCursor().position())
        found = self.suggest(text, position)
        if found is None:
            return
        written = text[found.start : position]
        if not written and not asked and text[position - 1 : position] != ".":
            return
        self._found = matching(found.words, written)
        if not self._found or [w.text for w in self._found] == [written]:
            return
        self._start = len(written)
        self._words.clear()
        muted = self.palette().color(QPalette.ColorRole.PlaceholderText)
        for word in self._found:
            about = QStandardItem(word.about)
            about.setForeground(muted)
            self._words.appendRow([QStandardItem(word.text), about])
        self.popup.setFont(self.font())
        self.popup.header().setStretchLastSection(True)
        self.popup.header().setSectionResizeMode(
            0, QHeaderView.ResizeMode.ResizeToContents
        )
        self.popup.setCurrentIndex(self.completer.completionModel().index(0, 0))
        place = self.cursorRect().translated(self.numbers_width(), 0)
        place.setWidth(_POPUP_WIDTH)
        self.completer.complete(place)

    def accept_word(self) -> None:
        """Write the word that is chosen in the list, in place of what was written."""
        row = self.popup.currentIndex().row()
        self.popup.hide()
        if not 0 <= row < len(self._found):
            return
        cursor = self.textCursor()
        cursor.movePosition(
            QTextCursor.MoveOperation.Left,
            QTextCursor.MoveMode.KeepAnchor,
            self._start,
        )
        cursor.insertText(self._found[row].inserted)
        self.setTextCursor(cursor)

    # -- the keyboard ------------------------------------------------------
    def keyPressEvent(self, event) -> None:
        key = event.key()
        if self.popup.isVisible() and key in (
            *(_Key.Key_Enter, _Key.Key_Return, _Key.Key_Tab),
            *(_Key.Key_Escape, _Key.Key_Backtab),
        ):
            if key == _Key.Key_Escape:
                self.popup.hide()
            else:
                self.accept_word()
            return
        control = event.modifiers() & (
            Qt.KeyboardModifier.ControlModifier | Qt.KeyboardModifier.MetaModifier
        )
        if control and key == _Key.Key_Space:
            self.complete(asked=True)
        elif self.isReadOnly() or control:
            super().keyPressEvent(event)
        elif key in (_Key.Key_Tab, _Key.Key_Backtab):
            self._indent(key == _Key.Key_Backtab)
        elif key in (_Key.Key_Return, _Key.Key_Enter):
            self._new_line()
        else:
            super().keyPressEvent(event)
            self._typed(event.text(), key)

    def _typed(self, text: str, key: int) -> None:
        if (
            text
            and (text.isalnum() or text in "_.@")
            or key == _Key.Key_Backspace
            and self.popup.isVisible()
        ):
            self.complete()
        else:
            self.popup.hide()

    def _indent(self, back: bool) -> None:
        """Move the chosen lines, or write the spaces of a tab."""
        cursor = self.textCursor()
        if not cursor.hasSelection() and not back:
            cursor.insertText(_TAB)
            return
        document = self.document()
        first = document.findBlock(cursor.selectionStart()).blockNumber()
        last = document.findBlock(cursor.selectionEnd()).blockNumber()
        cursor.beginEditBlock()
        for number in range(first, last + 1):
            block = document.findBlockByNumber(number)
            line = QTextCursor(block)
            if not back:
                line.insertText(_TAB)
            else:
                text = block.text()
                spaces = len(text[: len(_TAB)]) - len(text[: len(_TAB)].lstrip(" "))
                line.movePosition(
                    QTextCursor.MoveOperation.Right,
                    QTextCursor.MoveMode.KeepAnchor,
                    spaces,
                )
                line.removeSelectedText()
        cursor.endEditBlock()

    def _new_line(self) -> None:
        """Begin a line below the start of this one, and deeper after a colon."""
        cursor = self.textCursor()
        before = cursor.block().text()[: cursor.positionInBlock()]
        indent = before[: len(before) - len(before.lstrip(" "))]
        if before.rstrip().endswith(":"):
            # The keys of an item of a list begin after its dash.
            words = before.lstrip(" ")
            deeper = _TAB * (words.startswith("- ") + 1)
            indent += deeper
        cursor.insertText(f"\n{indent}")
        self.setTextCursor(cursor)
        self.ensureCursorVisible()
