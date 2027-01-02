"""The themes of the app: the one of the system, or a light or a dark one."""

from enum import StrEnum

from PySide6.QtCore import QSettings, Qt
from PySide6.QtGui import QColor, QPalette
from PySide6.QtWidgets import QApplication

_KEY = "theme"
_MIDDLE = 128


class Theme(StrEnum):
    SYSTEM = "Same as the system"
    LIGHT = "Light"
    DARK = "Dark"


_Role = QPalette.ColorRole
#: Theme -> the color of each part of the window.
_COLORS = {
    Theme.LIGHT: {
        _Role.Window: "#f0f1f3",
        _Role.WindowText: "#1d2733",
        _Role.Base: "#ffffff",
        _Role.AlternateBase: "#f6f7f9",
        _Role.Text: "#1d2733",
        _Role.Button: "#f0f1f3",
        _Role.ButtonText: "#1d2733",
        _Role.ToolTipBase: "#ffffff",
        _Role.ToolTipText: "#1d2733",
        _Role.PlaceholderText: "#66717d",
        _Role.Highlight: "#2f6fbf",
        _Role.HighlightedText: "#ffffff",
        _Role.Link: "#1a5fb4",
    },
    Theme.DARK: {
        _Role.Window: "#25282d",
        _Role.WindowText: "#e6e8eb",
        _Role.Base: "#1b1d21",
        _Role.AlternateBase: "#2b2f35",
        _Role.Text: "#e6e8eb",
        _Role.Button: "#363b42",
        _Role.ButtonText: "#e6e8eb",
        _Role.ToolTipBase: "#363b42",
        _Role.ToolTipText: "#e6e8eb",
        _Role.PlaceholderText: "#9aa3ad",
        _Role.Highlight: "#2f6fbf",
        _Role.HighlightedText: "#ffffff",
        _Role.Link: "#7fb4ff",
    },
}
#: What cannot be used now.
_DISABLED = {Theme.LIGHT: "#a3abb4", Theme.DARK: "#6d757f"}
_SCHEMES = {
    Theme.SYSTEM: Qt.ColorScheme.Unknown,
    Theme.LIGHT: Qt.ColorScheme.Light,
    Theme.DARK: Qt.ColorScheme.Dark,
}


def _palette(theme: Theme) -> QPalette:
    """The colors of ``theme``. An empty palette is the one of the system."""
    if theme is Theme.SYSTEM:
        return QPalette()
    colors = _COLORS[theme]
    # Qt makes the colors of the borders from these two.
    palette = QPalette(QColor(colors[_Role.Button]), QColor(colors[_Role.Window]))
    for role, color in colors.items():
        palette.setColor(role, QColor(color))
    for role in (_Role.WindowText, _Role.Text, _Role.ButtonText):
        disabled = QColor(_DISABLED[theme])
        palette.setColor(QPalette.ColorGroup.Disabled, role, disabled)
    return palette


def apply(theme: Theme) -> None:
    """Show every window with ``theme``."""
    # The bar of the window and the menus are the system's, which takes this word.
    QApplication.styleHints().setColorScheme(_SCHEMES[theme])
    QApplication.setPalette(_palette(theme))


def _settings() -> QSettings:
    return QSettings("debussy-labs", "debussy-gui")


def saved() -> Theme:
    """The theme that the user chose, in this session or in one before."""
    found = _settings().value(_KEY)
    return Theme[found] if found in Theme.__members__ else Theme.SYSTEM


def choose(theme: Theme) -> None:
    """Show ``theme``, now and the next times."""
    _settings().setValue(_KEY, theme.name)
    apply(theme)


def is_dark(palette: QPalette) -> bool:
    return palette.color(_Role.Window).lightness() < _MIDDLE
