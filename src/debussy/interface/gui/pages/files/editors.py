"""The editors of text that this machine has, and how to open a file with one."""

import os
import shutil
import sys
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path

from debussy.core.local import WINDOWS

MACOS = sys.platform == "darwin"

#: The name of an editor -> the folder of its app, in the ones that macOS has for them.
_MACOS = {
    "Visual Studio Code": "Visual Studio Code.app",
    "VSCodium": "VSCodium.app",
    "Cursor": "Cursor.app",
    "Zed": "Zed.app",
    "Sublime Text": "Sublime Text.app",
    "PyCharm": "PyCharm.app",
    "PyCharm CE": "PyCharm CE.app",
    "IntelliJ IDEA": "IntelliJ IDEA.app",
    "BBEdit": "BBEdit.app",
    "Xcode": "Xcode.app",
    "TextEdit": "TextEdit.app",
}
#: The same on Windows, from a folder of a variable of the system.
_WINDOWS = {
    "Visual Studio Code": (
        ("LOCALAPPDATA", "Programs/Microsoft VS Code/Code.exe"),
        ("PROGRAMFILES", "Microsoft VS Code/Code.exe"),
    ),
    "VSCodium": (
        ("LOCALAPPDATA", "Programs/VSCodium/VSCodium.exe"),
        ("PROGRAMFILES", "VSCodium/VSCodium.exe"),
    ),
    "Cursor": (("LOCALAPPDATA", "Programs/cursor/Cursor.exe"),),
    "Sublime Text": (("PROGRAMFILES", "Sublime Text/sublime_text.exe"),),
    "Notepad++": (("PROGRAMFILES", "Notepad++/notepad++.exe"),),
    "Notepad": (("SYSTEMROOT", "System32/notepad.exe"),),
}
#: The commands on Linux.
_LINUX = {
    "Visual Studio Code": "code",
    "VSCodium": "codium",
    "Cursor": "cursor",
    "Zed": "zed",
    "Sublime Text": "subl",
    "PyCharm": "pycharm",
    "Kate": "kate",
    "GNOME Text Editor": "gnome-text-editor",
    "gedit": "gedit",
}


@dataclass(frozen=True)
class Editor:
    name: str
    #: Its program or, on macOS, the folder of its app.
    path: Path

    def command(self, file: Path) -> tuple[str, list[str]]:
        """The program that opens ``file``, and its arguments."""
        if self.path.suffix == ".app":
            return "/usr/bin/open", ["-a", str(self.path), str(file)]
        return str(self.path), [str(file)]


def editor_at(path: Path) -> Editor:
    """The editor that the user found by themselves."""
    return next(
        (editor for editor in installed_editors() if editor.path == path),
        Editor(path.stem, path),
    )


def installed_editors() -> list[Editor]:
    """The known editors of this machine."""
    if MACOS:
        found = _on_macos((Path("/Applications"), Path.home() / "Applications"))
    elif WINDOWS:
        found = _on_windows(os.environ)
    else:
        found = _on_linux()
    editors: dict[str, Editor] = {}
    for editor in found:
        editors.setdefault(editor.name, editor)  # the first place of each
    return list(editors.values())


def _on_macos(folders: tuple[Path, ...]) -> Iterator[Editor]:
    system = Path("/System/Applications")  # TextEdit
    for name, app in _MACOS.items():
        for folder in (*folders, system):
            if (folder / app).is_dir():
                yield Editor(name, folder / app)


def _on_windows(variables: Mapping[str, str]) -> Iterator[Editor]:
    for name, places in _WINDOWS.items():
        for variable, program in places:
            folder = variables.get(variable)
            if folder and (Path(folder) / program).is_file():
                yield Editor(name, Path(folder) / program)


def _on_linux() -> Iterator[Editor]:
    for name, command in _LINUX.items():
        program = shutil.which(command)
        if program:
            yield Editor(name, Path(program))
